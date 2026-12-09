package hook

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
	"github.com/finleyge/agy-delta/internal/store"
)

// Run reads an Antigravity hook payload from r, dispatches it to the daemon over Unix socket,
// and writes a valid camelCase JSON response to w.
// Hooks strictly fail-open on errors so a broken daemon never blocks Antigravity tool execution.
func Run(ctx context.Context, eventFlag string, r io.Reader, w io.Writer, dataDir string, selfBin string) error {
	if dataDir == "" {
		dataDir = store.ResolveDataDir()
	}
	client := daemon.NewIPCClient(dataDir)
	return RunWithClient(ctx, eventFlag, r, w, dataDir, selfBin, client, true)
}

// RunWithClient dispatches a hook payload using a provided IPCClient (used in unit tests).
func RunWithClient(ctx context.Context, eventFlag string, r io.Reader, w io.Writer, dataDir string, selfBin string, client *daemon.IPCClient, autoStart bool) error {
	if dataDir == "" {
		dataDir = store.ResolveDataDir()
	}
	raw, err := io.ReadAll(io.LimitReader(r, 4*1024*1024))
	if err != nil {
		logHookErr(dataDir, "read stdin: %v", err)
		writeFailOpen(w, eventFlag)
		return nil
	}

	var payload daemon.HookPayload
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			logHookErr(dataDir, "decode hook payload: %v", err)
			writeFailOpen(w, eventFlag)
			return nil
		}
	}
	if payload.HookEventName == "" {
		payload.HookEventName = eventFlag
	}
	payload.CallerPID = os.Getppid()
	if vis := strings.TrimSpace(os.Getenv("AGY_DELTA_AUTO_BIND_VISIBILITY")); vis == "private" || vis == "organization" {
		payload.AutoBindVisibility = vis
	}
	if payload.ExternalThreadID == "" {
		payload.ExternalThreadID = strings.TrimSpace(os.Getenv("WT_THREAD_ID"))
	}
	if payload.ExternalWorktreeRef == "" {
		payload.ExternalWorktreeRef = strings.TrimSpace(os.Getenv("WT_WORKTREE_REF"))
	}
	if payload.ExternalMountDir == "" {
		payload.ExternalMountDir = strings.TrimSpace(os.Getenv("WT_DIR"))
	}
	if payload.ExternalNodeID == "" {
		payload.ExternalNodeID = strings.TrimSpace(os.Getenv("DELTA_MUX_NODE_ID"))
	}
	if !payload.ExternalManagedMount {
		switch strings.ToLower(strings.TrimSpace(os.Getenv("DELTA_MUX_MANAGED_MOUNT"))) {
		case "1", "true", "yes":
			payload.ExternalManagedMount = true
		}
	}
	if payload.AgyLSAddress == "" {
		payload.AgyLSAddress = strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	}
	if payload.AgyCSRFToken == "" {
		payload.AgyCSRFToken = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	}

	timeout := 4 * time.Second
	if payload.HookEventName == "SessionStart" {
		// SessionStart may wait briefly for the initial Delta watch snapshot on large threads.
		timeout = 8 * time.Second
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if autoStart {
		if err := client.EnsureDaemon(hctx, selfBin); err != nil {
			logHookErr(dataDir, "ensure daemon: %v", err)
			writeFailOpen(w, payload.HookEventName)
			return nil
		}
	}

	var resp daemon.HookResponse
	if err := client.PostJSON(hctx, "/api/hook", payload, &resp); err != nil {
		logHookErr(dataDir, "dispatch %s: %v", payload.HookEventName, err)
		writeFailOpen(w, payload.HookEventName)
		return nil
	}
	if payload.HookEventName == "PreToolUse" && resp.Decision == "" {
		resp.Decision = "allow"
	}
	if payload.HookEventName == "PostToolUse" {
		resp.Decision = ""
	}
	// Strip systemMessage.metadata as defense-in-depth against Antigravity's
	// utils.ScrubInternalFields panic on non-empty map<string, string> fields.
	for i := range resp.InjectSteps {
		if resp.InjectSteps[i].SystemMessage != nil {
			resp.InjectSteps[i].SystemMessage.Metadata = nil
		}
	}

	out, err := json.Marshal(resp)
	if err != nil {
		logHookErr(dataDir, "marshal response: %v", err)
		writeFailOpen(w, payload.HookEventName)
		return nil
	}
	_, _ = fmt.Fprintln(w, string(out))
	return nil
}

func writeFailOpen(w io.Writer, eventName string) {
	if eventName == "PreToolUse" {
		_, _ = fmt.Fprintln(w, `{"decision":"allow"}`)
		return
	}
	_, _ = fmt.Fprintln(w, "{}")
}

func logHookErr(dataDir, format string, args ...any) {
	_ = os.MkdirAll(dataDir, 0700)
	f, err := os.OpenFile(filepath.Join(dataDir, "hook.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return
	}
	defer f.Close()
	msg := fmt.Sprintf(format, args...)
	_, _ = fmt.Fprintf(f, "%s %s\n", time.Now().UTC().Format(time.RFC3339), msg)
}
