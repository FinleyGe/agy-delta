package delta

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/finleyge/agy-delta/internal/protocol"
)

// Client wraps invocations to the `delta` CLI binary with `--json`.
type Client struct {
	BinPath string
	Env     []string
}

// FindBinary locates the `delta` executable in order:
// DELTA_BIN env var -> PATH -> ~/.local/bin/delta -> /opt/homebrew/bin/delta -> /usr/local/bin/delta.
func FindBinary() (string, error) {
	if envBin := strings.TrimSpace(os.Getenv("DELTA_BIN")); envBin != "" {
		if info, err := os.Stat(envBin); err == nil && !info.IsDir() {
			return envBin, nil
		}
		return "", fmt.Errorf("DELTA_BIN %q is not a valid file", envBin)
	}
	if p, err := exec.LookPath("delta"); err == nil {
		return p, nil
	}
	home, _ := os.UserHomeDir()
	candidates := []string{
		filepath.Join(home, ".local", "bin", "delta"),
		"/opt/homebrew/bin/delta",
		"/usr/local/bin/delta",
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if info, err := os.Stat(c); err == nil && !info.IsDir() && info.Mode()&0111 != 0 {
			return c, nil
		}
	}
	return "", fmt.Errorf("delta CLI binary not found (checked DELTA_BIN, PATH, ~/.local/bin/delta, /opt/homebrew/bin/delta, /usr/local/bin/delta)")
}

// NewClient constructs a Client using FindBinary if binPath is empty.
func NewClient(binPath string) (*Client, error) {
	if binPath == "" {
		var err error
		binPath, err = FindBinary()
		if err != nil {
			return nil, err
		}
	}
	return &Client{BinPath: binPath}, nil
}

// CleanEnv strips Delta agent-thread context variables that can hijack child `delta` CLI calls.
func CleanEnv(base []string) []string {
	out := make([]string, 0, len(base))
	for _, kv := range base {
		if strings.HasPrefix(kv, "DELTA_CURRENT_THREAD_ID=") ||
			strings.HasPrefix(kv, "DELTA_CLI_INTEGRATION=") ||
			strings.HasPrefix(kv, "DELTA_THREAD_TITLE=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func (c *Client) effectiveEnv() []string {
	env := CleanEnv(os.Environ())
	if len(c.Env) > 0 {
		env = append(env, c.Env...)
	}
	return env
}

func (c *Client) run(ctx context.Context, dir string, stdin []byte, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, c.BinPath, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = c.effectiveEnv()
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil && err != nil {
		return stdout.Bytes(), stderr.Bytes(), &CommandError{
			Code:    "timeout",
			Message: fmt.Sprintf("delta %s timed out or cancelled: %v", strings.Join(args, " "), ctx.Err()),
		}
	}
	if err != nil {
		return stdout.Bytes(), stderr.Bytes(), SanitizeCLIError("delta "+strings.Join(args, " "), stdout.Bytes(), stderr.Bytes(), err)
	}
	return stdout.Bytes(), stderr.Bytes(), nil
}

func (c *Client) runJSON(ctx context.Context, dir string, stdin []byte, args ...string) ([]byte, []byte, error) {
	fullArgs := append([]string{"--json"}, args...)
	stdout, stderr, err := c.run(ctx, dir, stdin, fullArgs...)
	if err != nil {
		return stdout, stderr, err
	}
	if ce := extractEnvelopeError(stdout); ce != nil {
		return stdout, stderr, ce
	}
	return stdout, stderr, nil
}

// Contract calls `delta --json thread contract`.
func (c *Client) Contract(ctx context.Context) (Contract, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "contract")
	if err != nil {
		return Contract{}, err
	}
	var res Contract
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return Contract{}, fmt.Errorf("decode thread contract: %w", err)
	}
	return res, nil
}

// AuthStatus calls `delta --json auth status`.
func (c *Client) AuthStatus(ctx context.Context) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "auth", "status")
	if err != nil {
		return nil, err
	}
	return decodeGeneric(out)
}

// OrgList calls `delta --json org list`.
func (c *Client) OrgList(ctx context.Context) (any, error) {
	out, _, err := c.runJSON(ctx, "", nil, "org", "list")
	if err != nil {
		return nil, err
	}
	var res any
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return nil, fmt.Errorf("decode org list: %w", err)
	}
	return res, nil
}

// OrgCurrent calls `delta --json org current`.
func (c *Client) OrgCurrent(ctx context.Context) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "org", "current")
	if err != nil {
		return nil, err
	}
	return decodeGeneric(out)
}

// OrgSwitch calls `delta --json org switch <orgID>`.
func (c *Client) OrgSwitch(ctx context.Context, orgID string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "org", "switch", orgID)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// OrgInvite calls `delta --json org invite <email>...`.
func (c *Client) OrgInvite(ctx context.Context, emails []string) (GenericResult, error) {
	args := append([]string{"org", "invite"}, emails...)
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadCreateOptions configures `delta thread create`.
type ThreadCreateOptions struct {
	Source            string
	ExternalID        string
	Organization      string
	Visibility        string // "private" | "organization"
	Title             string
	Parent            string
	Name              string
	SharedWorktrees   bool
	IsolatedWorktrees bool
}

// ThreadCreate calls `delta --json thread create`.
func (c *Client) ThreadCreate(ctx context.Context, opts ThreadCreateOptions) (ThreadCreateResult, error) {
	args := []string{"thread", "create"}
	if opts.Source != "" {
		args = append(args, "--source", opts.Source)
	}
	if opts.ExternalID != "" {
		args = append(args, "--external-id", opts.ExternalID)
	}
	if opts.Organization != "" {
		args = append(args, "--organization", opts.Organization)
	}
	visibility := opts.Visibility
	if visibility == "" && opts.Source != "" && opts.Parent == "" {
		visibility = "private"
	}
	if visibility != "" {
		args = append(args, "--visibility", visibility)
	}
	if opts.Title != "" && opts.Source == "" {
		args = append(args, "--title", opts.Title)
	}
	if opts.Parent != "" {
		args = append(args, "--parent", opts.Parent)
	}
	if opts.Name != "" {
		args = append(args, "--name", opts.Name)
	}
	if opts.SharedWorktrees {
		args = append(args, "--shared-worktrees")
	}
	if opts.IsolatedWorktrees {
		args = append(args, "--isolated-worktrees")
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return ThreadCreateResult{}, err
	}
	var res ThreadCreateResult
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadCreateResult{}, fmt.Errorf("decode thread create: %w", err)
	}
	if res.ThreadID == "" {
		return ThreadCreateResult{}, fmt.Errorf("thread create returned empty thread_id")
	}
	return res, nil
}

// ThreadStatus calls `delta --json thread status <thread> --source <source> --external-id <externalID>`.
func (c *Client) ThreadStatus(ctx context.Context, thread, source, externalID string) (ThreadStatus, error) {
	args := []string{"thread", "status", thread, "--source", source, "--external-id", externalID}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return ThreadStatus{}, err
	}
	var res ThreadStatus
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadStatus{}, fmt.Errorf("decode thread status: %w", err)
	}
	return res, nil
}

// ThreadShare calls `delta --json thread share <thread> --visibility <visibility>`.
func (c *Client) ThreadShare(ctx context.Context, thread, visibility string) (ThreadShareResult, error) {
	if visibility == "" {
		visibility = "organization"
	}
	out, _, err := c.runJSON(ctx, "", nil, "thread", "share", thread, "--visibility", visibility)
	if err != nil {
		return ThreadShareResult{}, err
	}
	var res ThreadShareResult
	if len(bytes.TrimSpace(out)) == 0 {
		return res, nil
	}
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadShareResult{}, fmt.Errorf("decode thread share: %w", err)
	}
	return res, nil
}

// ThreadUnshare calls `delta --json thread unshare <thread>`.
func (c *Client) ThreadUnshare(ctx context.Context, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "unshare", thread)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadInvite calls `delta --json thread invite <thread> <email>...`.
func (c *Client) ThreadInvite(ctx context.Context, thread string, emails []string) (ThreadInviteResult, error) {
	args := append([]string{"thread", "invite", thread}, emails...)
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return ThreadInviteResult{}, err
	}
	var res ThreadInviteResult
	if len(bytes.TrimSpace(out)) == 0 {
		return res, nil
	}
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadInviteResult{}, fmt.Errorf("decode thread invite: %w", err)
	}
	return res, nil
}

// ThreadAppend pipes schema-1 JSONL records to `delta --json thread append`.
// It returns all receipts emitted before any error so partial batches are never lost.
func (c *Client) ThreadAppend(
	ctx context.Context,
	thread, source, externalID, producerName, acknowledge string,
	records []protocol.Record,
) ([]AppendReceipt, error) {
	if len(records) == 0 {
		return nil, nil
	}
	var buf bytes.Buffer
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			return nil, fmt.Errorf("marshal record seq %d: %w", rec.Sequence, err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}

	args := []string{
		"thread", "append", thread,
		"--source", source,
		"--external-id", externalID,
	}
	if producerName != "" {
		args = append(args, "--producer-name", producerName)
	}
	if acknowledge != "" {
		args = append(args, "--acknowledge", acknowledge)
	}

	stdout, stderr, runErr := c.runJSON(ctx, "", buf.Bytes(), args...)
	receipts, lineErr := parseAppendReceipts(stdout, thread)
	if lineErr != nil {
		return receipts, lineErr
	}
	if runErr != nil {
		return receipts, runErr
	}
	if len(receipts) == 0 {
		return nil, &CommandError{
			Code:    "invalid_acknowledgment",
			Message: fmt.Sprintf("thread append returned no receipts (stderr: %s)", strings.TrimSpace(string(stderr))),
		}
	}
	return receipts, nil
}

func parseAppendReceipts(stdout []byte, thread string) ([]AppendReceipt, error) {
	var receipts []AppendReceipt
	lines := strings.Split(strings.TrimSpace(string(stdout)), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if ce := extractEnvelopeError([]byte(line)); ce != nil {
			return receipts, ce
		}
		var r AppendReceipt
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			return receipts, &CommandError{
				Code:    "invalid_acknowledgment",
				Message: fmt.Sprintf("invalid JSON receipt %q: %v", line, err),
			}
		}
		if r.Operation != "appended" || r.ThreadID != thread || r.Sequence <= 0 || r.NextSequence <= r.Sequence {
			return receipts, &CommandError{
				Code:    "invalid_acknowledgment",
				Message: fmt.Sprintf("malformed receipt for thread %s: %+v", thread, r),
			}
		}
		switch r.Disposition {
		case "recorded", "duplicate", "fenced":
		default:
			return receipts, &CommandError{
				Code:    "invalid_acknowledgment",
				Message: fmt.Sprintf("unknown receipt disposition %q", r.Disposition),
			}
		}
		receipts = append(receipts, r)
	}
	return receipts, nil
}

// ThreadStop calls `delta --json thread stop <thread>`.
func (c *Client) ThreadStop(ctx context.Context, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "stop", thread)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadShow calls `delta --json thread show <thread> [--format ...] [--messages ...]`.
func (c *Client) ThreadShow(ctx context.Context, thread, format, messagesRange string) (any, error) {
	args := []string{"thread", "show", thread}
	if format != "" {
		args = append(args, "--format", format)
	}
	if messagesRange != "" {
		args = append(args, "--messages", messagesRange)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	var res any
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return string(out), nil
	}
	return res, nil
}

// ThreadFork calls `delta --json thread fork <thread>`.
func (c *Client) ThreadFork(ctx context.Context, thread, name string, subthread, sharedWorktrees bool) (ThreadForkResult, error) {
	args := []string{"thread", "fork", thread}
	if name != "" {
		args = append(args, "--name", name)
	}
	if subthread {
		args = append(args, "--subthread")
	}
	if sharedWorktrees {
		args = append(args, "--shared-worktrees")
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return ThreadForkResult{}, err
	}
	var res ThreadForkResult
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadForkResult{}, fmt.Errorf("decode thread fork: %w", err)
	}
	return res, nil
}

// ThreadDiscard calls `delta --json thread discard <thread> [--force]`.
func (c *Client) ThreadDiscard(ctx context.Context, thread string, force bool) (GenericResult, error) {
	args := []string{"thread", "discard", thread}
	if force {
		args = append(args, "--force")
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadMerge calls `delta --json thread merge <source> --into <dest>`.
func (c *Client) ThreadMerge(ctx context.Context, sourceThread, destThread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "merge", sourceThread, "--into", destThread)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadList calls `delta --json thread list [--subagents]`.
func (c *Client) ThreadList(ctx context.Context, subagents bool) ([]ThreadListItem, error) {
	args := []string{"thread", "list"}
	if subagents {
		args = append(args, "--subagents")
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	var res []ThreadListItem
	if len(bytes.TrimSpace(out)) == 0 {
		return res, nil
	}
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return nil, fmt.Errorf("decode thread list: %w", err)
	}
	return res, nil
}

// ThreadTree calls `delta --json thread tree [--cursor N] [thread]`.
func (c *Client) ThreadTree(ctx context.Context, thread string, cursor int) (ThreadTreeResult, error) {
	args := []string{"thread", "tree"}
	if cursor > 0 {
		args = append(args, "--cursor", strconv.Itoa(cursor))
	}
	if strings.TrimSpace(thread) != "" {
		args = append(args, strings.TrimSpace(thread))
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return ThreadTreeResult{}, err
	}
	var res ThreadTreeResult
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return ThreadTreeResult{}, fmt.Errorf("decode thread tree: %w", err)
	}
	return res, nil
}

// ThreadSearch calls `delta --json thread search [--local] [--subagents] [-n limit] [--similar-to thread] [-- query]`.
func (c *Client) ThreadSearch(ctx context.Context, opts ThreadSearchOptions) (GenericResult, error) {
	args := []string{"thread", "search"}
	if opts.Local {
		args = append(args, "--local")
	}
	if opts.Subagents {
		args = append(args, "--subagents")
	}
	if opts.Limit > 0 {
		args = append(args, "-n", strconv.Itoa(opts.Limit))
	}
	if s := strings.TrimSpace(opts.SimilarTo); s != "" {
		args = append(args, "--similar-to", s)
	}
	if q := strings.TrimSpace(opts.Query); q != "" {
		args = append(args, "--", q)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGeneric(out)
}

// ThreadSend calls `delta --json thread send [--from sender] <thread>` passing message via stdin.
func (c *Client) ThreadSend(ctx context.Context, thread, message, fromThread string) (GenericResult, error) {
	args := []string{"thread", "send"}
	if f := strings.TrimSpace(fromThread); f != "" {
		args = append(args, "--from", f)
	}
	args = append(args, strings.TrimSpace(thread))
	out, _, err := c.runJSON(ctx, "", []byte(message), args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadArchive calls `delta --json thread archive <thread>`.
func (c *Client) ThreadArchive(ctx context.Context, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "archive", strings.TrimSpace(thread))
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// ThreadUnarchive calls `delta --json thread unarchive <thread>`.
func (c *Client) ThreadUnarchive(ctx context.Context, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "thread", "unarchive", strings.TrimSpace(thread))
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// NormalizeOpenTarget converts a bare Delta thread ID or join ID into a URL suitable for `delta open`.
func NormalizeOpenTarget(target string) string {
	t := strings.TrimSpace(target)
	if t == "" {
		return ""
	}
	if strings.Contains(t, "://") || strings.HasPrefix(t, "/") || strings.HasPrefix(t, ".") || strings.HasPrefix(t, "~") {
		return t
	}
	if strings.HasPrefix(t, "thread_") {
		return "https://delta.dev/join/" + t
	}
	return "delta://thread/" + t
}

// Open calls `delta open [target]` (without --json, which `delta open` rejects).
func (c *Client) Open(ctx context.Context, target string) (GenericResult, error) {
	args := []string{"open"}
	norm := NormalizeOpenTarget(target)
	if norm != "" {
		args = append(args, norm)
	}
	if _, _, err := c.run(ctx, "", nil, args...); err != nil {
		return nil, err
	}
	res := GenericResult{"ok": true}
	if norm != "" {
		res["target"] = norm
	}
	return res, nil
}

// CaptureStart calls `delta --json thread capture start`.
func (c *Client) CaptureStart(ctx context.Context, thread, source, externalID, toolCallID string, ownerPID int, startedAt time.Time) error {
	args := []string{
		"thread", "capture", "start", thread,
		"--source", source,
		"--external-id", externalID,
		"--tool-call-id", toolCallID,
	}
	if ownerPID > 0 {
		args = append(args, "--owner-pid", strconv.Itoa(ownerPID))
	}
	if !startedAt.IsZero() {
		args = append(args, "--started-at", strconv.FormatInt(startedAt.UnixMilli(), 10))
	}
	_, _, err := c.runJSON(ctx, "", nil, args...)
	return err
}

// CaptureStop calls `delta --json thread capture stop`.
func (c *Client) CaptureStop(ctx context.Context, thread, source, externalID, toolCallID string, endedAt time.Time) error {
	args := []string{
		"thread", "capture", "stop", thread,
		"--source", source,
		"--external-id", externalID,
		"--tool-call-id", toolCallID,
	}
	if !endedAt.IsZero() {
		args = append(args, "--ended-at", strconv.FormatInt(endedAt.UnixMilli(), 10))
	}
	_, _, err := c.runJSON(ctx, "", nil, args...)
	return err
}

// WorktreeCreate calls `delta --json worktree create <repoDir> [revision] [--organization ...]`.
func (c *Client) WorktreeCreate(ctx context.Context, repoDir, revision, orgID string) (WorktreeCreateResult, error) {
	args := []string{"worktree", "create", repoDir}
	if revision != "" {
		args = append(args, revision)
	}
	if orgID != "" {
		args = append(args, "--organization", orgID)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return WorktreeCreateResult{}, err
	}
	var res WorktreeCreateResult
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return WorktreeCreateResult{}, fmt.Errorf("decode worktree create: %w", err)
	}
	if res.Reference == "" {
		return WorktreeCreateResult{}, fmt.Errorf("worktree create returned empty reference")
	}
	return res, nil
}

// WorktreeAttach calls `delta --json worktree attach <reference> --thread <thread>`.
func (c *Client) WorktreeAttach(ctx context.Context, reference, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "worktree", "attach", reference, "--thread", thread)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// WorktreeDetach calls `delta --json worktree detach <reference> --thread <thread>`.
func (c *Client) WorktreeDetach(ctx context.Context, reference, thread string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "worktree", "detach", reference, "--thread", thread)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// WorktreeList calls `delta --json worktree list [--thread <thread>]`.
func (c *Client) WorktreeList(ctx context.Context, thread string) (any, error) {
	args := []string{"worktree", "list"}
	if thread != "" {
		args = append(args, "--thread", thread)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	var res any
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return nil, fmt.Errorf("decode worktree list: %w", err)
	}
	return res, nil
}

// WorktreeDiff calls `delta --json worktree diff <worktreeRef> --merge <sourceRef> [--version <ver>]`.
func (c *Client) WorktreeDiff(ctx context.Context, worktreeRef, mergeSourceRef, version string) (GenericResult, error) {
	args := []string{"worktree", "diff", worktreeRef, "--merge", mergeSourceRef}
	if version != "" {
		args = append(args, "--version", version)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// WorktreeMerge calls `delta --json worktree merge <sourceRef> --into <destRef> [--version <ver>]`.
func (c *Client) WorktreeMerge(ctx context.Context, sourceRef, destRef, version string) (GenericResult, error) {
	args := []string{"worktree", "merge", sourceRef, "--into", destRef}
	if version != "" {
		args = append(args, "--version", version)
	}
	out, _, err := c.runJSON(ctx, "", nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// WorktreeSeparate calls `delta --json worktree separate <dir>`.
func (c *Client) WorktreeSeparate(ctx context.Context, dir string) (GenericResult, error) {
	out, _, err := c.runJSON(ctx, "", nil, "worktree", "separate", dir)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

// AddFiles calls `delta --json add [--force] <paths...>`.
func (c *Client) AddFiles(ctx context.Context, workDir string, paths []string, force bool) (GenericResult, error) {
	args := []string{"add"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, paths...)
	out, _, err := c.runJSON(ctx, workDir, nil, args...)
	if err != nil {
		return nil, err
	}
	return decodeGenericOrEmpty(out)
}

func decodeGeneric(out []byte) (GenericResult, error) {
	var res GenericResult
	if err := json.Unmarshal(bytes.TrimSpace(out), &res); err != nil {
		return nil, fmt.Errorf("decode json output: %w", err)
	}
	return res, nil
}

func decodeGenericOrEmpty(out []byte) (GenericResult, error) {
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return GenericResult{"ok": true}, nil
	}
	var res GenericResult
	if err := json.Unmarshal(trimmed, &res); err != nil {
		return GenericResult{"raw": string(trimmed)}, nil
	}
	return res, nil
}
