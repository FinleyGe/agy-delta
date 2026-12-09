package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/store"
)

// ToolCallPayload matches Antigravity's camelCase toolCall field in PreToolUse/PostToolUse.
type ToolCallPayload struct {
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args,omitempty"`
}

// HookPayload matches Antigravity's camelCase hook stdin JSON contract.
type HookPayload struct {
	ConversationID        string           `json:"conversationId"`
	WorkspacePaths        []string         `json:"workspacePaths,omitempty"`
	TranscriptPath        string           `json:"transcriptPath,omitempty"`
	ArtifactDirectoryPath string           `json:"artifactDirectoryPath,omitempty"`
	ModelName             string           `json:"modelName,omitempty"`
	LastUserInput         string           `json:"lastUserInput,omitempty"`
	HookEventName         string           `json:"hookEventName"`
	Cwd                   string           `json:"cwd,omitempty"`
	ToolCall              *ToolCallPayload `json:"toolCall,omitempty"`
	StepIdx               int              `json:"stepIdx,omitempty"`
	Error                 string           `json:"error,omitempty"`
	InvocationNum         int              `json:"invocationNum,omitempty"`
	InitialNumSteps       int              `json:"initialNumSteps,omitempty"`
	ExecutionNum          int              `json:"executionNum,omitempty"`
	TerminationReason     string           `json:"terminationReason,omitempty"`
	FullyIdle             bool             `json:"fullyIdle,omitempty"`
	ContinuationActive    bool             `json:"continuationActive,omitempty"`

	// Injected by `agy-delta hook` so daemon can track CLI process liveness.
	CallerPID          int    `json:"callerPid,omitempty"`
	AutoBindVisibility string `json:"autoBindVisibility,omitempty"`

	// External mount attach-mode metadata injected by `agy-delta hook` when running inside delta-mux.
	ExternalThreadID     string `json:"externalThreadId,omitempty"`
	ExternalWorktreeRef  string `json:"externalWorktreeRef,omitempty"`
	ExternalMountDir     string `json:"externalMountDir,omitempty"`
	ExternalNodeID       string `json:"externalNodeId,omitempty"`
	ExternalManagedMount bool   `json:"externalManagedMount,omitempty"`

	// Antigravity Language Server connection metadata forwarded per-hook so the shared daemon
	// can query ConversationService for the exact calling `agy` instance.
	AgyLSAddress string `json:"agyLsAddress,omitempty"`
	AgyCSRFToken string `json:"agyCsrfToken,omitempty"`
}

// InjectSystemMessage is the nested systemMessage shape required by Antigravity hooks.
// Note: Metadata MUST remain nil/omitted in hook responses because Antigravity's
// utils.ScrubInternalFields currently panics on non-empty map<string, string> fields
// ("type mismatch: cannot convert string to message"), causing the hook to fail open.
type InjectSystemMessage struct {
	SystemMessage string         `json:"systemMessage"`
	Metadata      map[string]any `json:"metadata,omitempty"`
}

// InjectErrorMessage renders a user-visible error step in Antigravity.
type InjectErrorMessage struct {
	UserMessage string `json:"userMessage"`
}

// InjectStep is one element of `injectSteps` in SessionStart/PreInvocation/PostInvocation.
type InjectStep struct {
	SystemMessage *InjectSystemMessage `json:"systemMessage,omitempty"`
	UserMessage   string               `json:"userMessage,omitempty"`
	ErrorMessage  *InjectErrorMessage  `json:"errorMessage,omitempty"`
}

// HookResponse matches Antigravity's camelCase stdout JSON contract across all hook events.
type HookResponse struct {
	Decision            string       `json:"decision,omitempty"`
	Reason              string       `json:"reason,omitempty"`
	InjectSteps         []InjectStep `json:"injectSteps,omitempty"`
	TerminationBehavior string       `json:"terminationBehavior,omitempty"`
}

// SessionSummary provides a live status snapshot for UI/MCP/doctor consumers.
type SessionSummary struct {
	Binding       *store.SessionBinding `json:"binding"`
	PendingCount  int                   `json:"pending_count"`
	Watching      bool                  `json:"watching"`
	Mounted       bool                  `json:"mounted"`
	ExternalMount bool                  `json:"external_mount,omitempty"`
	ManagedBy     string                `json:"managed_by,omitempty"`
	Presence      []delta.ThreadUser    `json:"presence,omitempty"`
	Worktrees     []delta.WatchWorktree `json:"worktrees,omitempty"`
	Children      []delta.WatchChild    `json:"children,omitempty"`
}

// StateSnapshot is returned by GET /api/state.
type StateSnapshot struct {
	PID         int              `json:"pid"`
	DataDir     string           `json:"data_dir"`
	DeltaBin    string           `json:"delta_bin,omitempty"`
	ContractErr string           `json:"contract_error,omitempty"`
	Sessions    []SessionSummary `json:"sessions"`
}

// ShareRequest configures POST /api/share.
type ShareRequest struct {
	ConversationID string   `json:"conversation_id"`
	Cwd            string   `json:"cwd,omitempty"`
	TranscriptPath string   `json:"transcript_path,omitempty"`
	Visibility     string   `json:"visibility,omitempty"` // "organization" | "private"
	Emails         []string `json:"emails,omitempty"`
	OrganizationID string   `json:"organization_id,omitempty"`
	Title          string   `json:"title,omitempty"`
}

// JoinPrepareRequest configures POST /api/join/prepare.
type JoinPrepareRequest struct {
	Link           string `json:"link"`
	Owner          string `json:"owner,omitempty"`
	RegisterJoin   bool   `json:"register_join"`
	ConversationID string `json:"conversation_id,omitempty"`
}

// SetupRequest configures POST /api/setup.
type SetupRequest struct {
	Cwd            string `json:"cwd"`
	Mode           string `json:"mode"` // "manual" | "private" | "organization"
	OrganizationID string `json:"organization_id,omitempty"`
}

// DaemonAPIVersion is bumped whenever daemon IPC routes or payload contracts change.
// Clients automatically replace a running daemon reporting a lower api_version.
const DaemonAPIVersion = 12

// HealthResponse is returned by GET /health on the daemon Unix socket.
type HealthResponse struct {
	OK         bool `json:"ok"`
	PID        int  `json:"pid"`
	APIVersion int  `json:"api_version"`
}

// IPCClient communicates with the running daemon over its Unix domain socket.
type IPCClient struct {
	SocketPath string
	DataDir    string
	HTTP       *http.Client
}

// NewIPCClient constructs an IPCClient targeting dataDir's daemon Unix socket.
func NewIPCClient(dataDir string) *IPCClient {
	if dataDir == "" {
		dataDir = store.ResolveDataDir()
	}
	sock := store.SocketPath(dataDir)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		},
	}
	return &IPCClient{
		SocketPath: sock,
		DataDir:    dataDir,
		HTTP: &http.Client{
			Transport: tr,
			Timeout:   60 * time.Second,
		},
	}
}

// EnsureDaemon connects to /health, starting or replacing a detached `agy-delta daemon` if needed.
func (c *IPCClient) EnsureDaemon(ctx context.Context, selfBin string) error {
	if hr, ok := c.Health(ctx); isCompatibleHealth(hr, ok) {
		return nil
	}
	if selfBin == "" {
		var err error
		selfBin, err = os.Executable()
		if err != nil {
			return fmt.Errorf("resolve self executable: %w", err)
		}
	}

	if err := os.MkdirAll(c.DataDir, 0700); err != nil {
		return err
	}
	lockPath := filepath.Join(c.DataDir, "daemon.start.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err == nil {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_EX)
		defer func() {
			_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
			_ = lf.Close()
		}()
	}

	// Re-check after acquiring lock in case a sibling hook or MCP process just started/upgraded it.
	hr, ok := c.Health(ctx)
	if isCompatibleHealth(hr, ok) {
		return nil
	}
	if ok && hr.PID > 0 && hr.PID != os.Getpid() {
		// Stale daemon with an older APIVersion; gracefully replace it before spawning the new one.
		stopStaleDaemon(ctx, hr.PID)
	}

	logPath := filepath.Join(c.DataDir, "daemon.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		logFile = nil
	}

	cmd := exec.Command(selfBin, "daemon")
	cmd.Env = append(cleanDaemonEnv(os.Environ()), "AGY_DELTA_DATA_DIR="+c.DataDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if logFile != nil {
		cmd.Stdout = logFile
		cmd.Stderr = logFile
	}
	if err := cmd.Start(); err != nil {
		if logFile != nil {
			_ = logFile.Close()
		}
		return fmt.Errorf("start daemon: %w", err)
	}
	if logFile != nil {
		_ = logFile.Close()
	}
	// Release child reference so hook exits immediately.
	_ = cmd.Process.Release()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if hr, ok := c.Health(ctx); isCompatibleHealth(hr, ok) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return fmt.Errorf("daemon did not become healthy (api_version >= %d) on %s within 3s (see %s)", DaemonAPIVersion, c.SocketPath, logPath)
}

func isCompatibleHealth(hr HealthResponse, ok bool) bool {
	return ok && hr.OK && hr.APIVersion >= DaemonAPIVersion
}

// cleanDaemonEnv strips per-thread Delta agent and delta-mux tab env vars so the shared
// background daemon never inherits session-scoped environment from whichever shell spawned it.
func cleanDaemonEnv(environ []string) []string {
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		if strings.HasPrefix(kv, "DELTA_CURRENT_THREAD_ID=") ||
			strings.HasPrefix(kv, "DELTA_CLI_INTEGRATION=") ||
			strings.HasPrefix(kv, "DELTA_THREAD_TITLE=") ||
			strings.HasPrefix(kv, "WT_THREAD_ID=") ||
			strings.HasPrefix(kv, "WT_WORKTREE_REF=") ||
			strings.HasPrefix(kv, "WT_DIR=") ||
			strings.HasPrefix(kv, "DELTA_MUX_NODE_ID=") ||
			strings.HasPrefix(kv, "DELTA_MUX_MANAGED_MOUNT=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func stopStaleDaemon(ctx context.Context, pid int) {
	if pid <= 0 || pid == os.Getpid() {
		return
	}
	_ = syscall.Kill(pid, syscall.SIGTERM)
	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !IsPIDAlive(pid) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	if IsPIDAlive(pid) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		killDeadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(killDeadline) && IsPIDAlive(pid) {
			time.Sleep(25 * time.Millisecond)
		}
	}
}

// Health queries GET /health on the daemon Unix socket and decodes its metadata.
func (c *IPCClient) Health(ctx context.Context) (HealthResponse, bool) {
	hc := &http.Client{
		Transport: c.HTTP.Transport,
		Timeout:   500 * time.Millisecond,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/health", nil)
	if err != nil {
		return HealthResponse{}, false
	}
	resp, err := hc.Do(req)
	if err != nil {
		return HealthResponse{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return HealthResponse{}, false
	}
	var hr HealthResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&hr); err != nil {
		return HealthResponse{}, false
	}
	return hr, hr.OK
}

// Healthy checks GET /health on the daemon Unix socket.
func (c *IPCClient) Healthy(ctx context.Context) bool {
	hr, ok := c.Health(ctx)
	return ok && hr.OK
}

// PostJSON sends a POST request to path on the daemon Unix socket and decodes the response into out.
func (c *IPCClient) PostJSON(ctx context.Context, path string, reqBody any, out any) error {
	return c.doJSON(ctx, http.MethodPost, path, reqBody, out)
}

// GetJSON sends a GET request to path on the daemon Unix socket and decodes the response into out.
func (c *IPCClient) GetJSON(ctx context.Context, path string, out any) error {
	return c.doJSON(ctx, http.MethodGet, path, nil, out)
}

func (c *IPCClient) doJSON(ctx context.Context, method, path string, reqBody any, out any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://unix"+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errPayload struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &errPayload) == nil && errPayload.Error != "" {
			return errors.New(errPayload.Error)
		}
		return fmt.Errorf("daemon %s %s returned HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode %s response: %w", path, err)
		}
	}
	return nil
}

// IsPIDAlive checks whether a process with pid is currently alive on this host.
func IsPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// ReadPIDFile reads a PID file if present.
func ReadPIDFile(path string) int {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return 0
	}
	return pid
}
