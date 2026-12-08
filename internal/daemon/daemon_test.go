package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/finleyge/agy-delta/internal/agy"
	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/remote"
	"github.com/finleyge/agy-delta/internal/store"
)

func buildDaemonFakeDelta(t *testing.T, appendLog string) string {
	t.Helper()
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "delta")
	script := `#!/bin/sh
if [ "$1" = "--json" ]; then
  shift
fi
case "$1 $2" in
  "thread contract")
    echo '{"operation":"contract","min":8,"max":13}'
    exit 0
    ;;
  "thread create")
    # Distinguish child subagent creation
    if printf '%s' "$*" | grep -q -- "--parent"; then
      echo '{"thread_id":"thread_child_1","reference":"ref_child_1"}'
    else
      echo '{"thread_id":"thread_main_1","url":"https://delta.dev/join/thread_main_1"}'
    fi
    exit 0
    ;;
  "thread status")
    echo '{"operation":"status","thread_id":"thread_main_1","url":"https://delta.dev/join/thread_main_1","title":"Demo","access":{"state":"granted","is_owner":true},"visibility":"organization","upload":null,"worktrees":{"status":"available","items":[]},"producer":{"source":"antigravity","external_id":"conv-1","next_sequence":1,"turn":null}}'
    exit 0
    ;;
  "thread share")
    echo '{"thread_id":"thread_main_1","url":"https://delta.dev/join/thread_main_1","visibility":"organization"}'
    exit 0
    ;;
  "thread append")
    shift 2
    THREAD="$1"
    while IFS= read -r line; do
      printf '%s\n' "$line" >> "` + appendLog + `"
      seq=$(printf '%s' "$line" | sed -n 's/.*"sequence":\([0-9]*\).*/\1/p')
      next=$((seq + 1))
      if [ "$seq" = "99" ]; then
        echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":$seq,\"next_sequence\":$next,\"duplicate\":false,\"version\":\"v1\",\"disposition\":\"fenced\",\"turn_sequence\":1}"
      else
        echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":$seq,\"next_sequence\":$next,\"duplicate\":false,\"version\":\"v1\",\"disposition\":\"recorded\",\"turn_sequence\":null}"
      fi
    done
    exit 0
    ;;
  "thread watch")
    echo '{"type":"ready","thread_id":"thread_main_1","producer":{"source":"antigravity","external_id":"conv-1","next_sequence":1,"turn":null}}'
    echo '{"type":"item","item":{"id":"remote_1","kind":"user_message","after_id":null,"turn_id":null,"author":{"user_id":"u2","name":"Teammate"},"created_at":100,"open":false,"content":{"text":"Please also add unit tests"}}}'
    echo '{"type":"live"}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  "worktree create")
    echo '{"reference":"wt_main_1"}'
    exit 0
    ;;
  "worktree attach"|"thread capture")
    echo '{"ok":true}'
    exit 0
    ;;
  "worktree mount")
    echo '{"operation":"mounted","reference":"wt_main_1"}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  *)
    echo '{"ok":true}'
    exit 0
    ;;
esac
`
	if err := os.WriteFile(scriptPath, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	return scriptPath
}

type mockRoundTrip func(*http.Request) (*http.Response, error)

func (f mockRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type handlerTransport struct {
	h http.Handler
}

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestDaemonShareHooksOutboxWatchAndSubagent(t *testing.T) {
	dataDir := t.TempDir()
	appendLog := filepath.Join(t.TempDir(), "appends.jsonl")
	fakeBin := buildDaemonFakeDelta(t, appendLog)
	dc, err := delta.NewClient(fakeBin)
	if err != nil {
		t.Fatal(err)
	}

	repoDir := t.TempDir()
	if out, err := exec.Command("git", "init", repoDir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, string(out))
	}

	ac := &agy.Client{
		Address:   "127.0.0.1:1",
		CSRFToken: "tok",
		HTTPClient: &http.Client{
			Transport: mockRoundTrip(func(r *http.Request) (*http.Response, error) {
				var req map[string]string
				_ = json.NewDecoder(r.Body).Decode(&req)
				parent := ""
				if req["conversationId"] == "conv-sub-1" {
					parent = "conv-1"
				}
				b, _ := json.Marshal(map[string]any{
					"id": req["conversationId"],
					"metadata": map[string]any{
						"parentConversationId": parent,
					},
					"annotations": map[string]any{"title": "Reviewer"},
				})
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(b)),
				}, nil
			}),
		},
	}

	d, err := New(Config{
		DataDir:     dataDir,
		DeltaClient: dc,
		AgyClient:   ac,
		IdleTTL:     time.Hour,
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srvErr := make(chan error, 1)
	go func() { srvErr <- d.Serve(ctx) }()

	// Verify Serve binds the Unix socket and creates daemon.pid cleanly.
	pidPath := filepath.Join(dataDir, "daemon.pid")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(pidPath); statErr == nil {
			break
		}
		select {
		case err := <-srvErr:
			t.Fatalf("daemon Serve exited early: %v", err)
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, statErr := os.Stat(pidPath); statErr != nil {
		t.Fatalf("daemon.pid not created: %v", statErr)
	}

	// Drive Daemon HTTP handler directly via httptest so tests run cleanly inside sandboxed AF_UNIX policies.
	ipc := &IPCClient{
		SocketPath: d.SocketPath(),
		DataDir:    dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   5 * time.Second,
		},
	}

	// Write transcript file for conv-1
	trPath := filepath.Join(t.TempDir(), "transcript.jsonl")
	_ = os.WriteFile(trPath, []byte(`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\nInitial ask\n</USER_REQUEST>"}`+"\n"), 0644)

	// 1. Share conv-1
	var shareResp map[string]any
	if err := ipc.PostJSON(ctx, "/api/share", ShareRequest{
		ConversationID: "conv-1",
		Cwd:            repoDir,
		TranscriptPath: trPath,
		Visibility:     "organization",
	}, &shareResp); err != nil {
		t.Fatalf("POST /api/share: %v", err)
	}
	if shareResp["thread_id"] != "thread_main_1" {
		t.Fatalf("unexpected share response: %+v", shareResp)
	}

	// Standalone session must report external_mount=false and own its mount.
	var standaloneStatus map[string]any
	if err := ipc.PostJSON(ctx, "/api/status", map[string]any{"conversation_id": "conv-1"}, &standaloneStatus); err != nil {
		t.Fatalf("POST /api/status standalone: %v", err)
	}
	if standaloneStatus["bound"] != true || standaloneStatus["external_mount"] != false {
		t.Fatalf("expected standalone bound=true external_mount=false, got %+v", standaloneStatus)
	}
	if sum, _ := standaloneStatus["summary"].(map[string]any); sum["mounted"] != true {
		t.Fatalf("expected standalone summary.mounted=true, got %+v", sum)
	}

	// Wait briefly for watch snapshot `remote_1` to arrive
	time.Sleep(250 * time.Millisecond)

	// 2. PreInvocation should inject remote_1 teammate message
	var preResp HookResponse
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "PreInvocation",
		LastUserInput:  "Second turn prompt",
		TranscriptPath: trPath,
		Cwd:            repoDir,
	}, &preResp); err != nil {
		t.Fatalf("PreInvocation: %v", err)
	}
	if len(preResp.InjectSteps) == 0 || !strings.Contains(preResp.InjectSteps[0].SystemMessage.SystemMessage, "Please also add unit tests") {
		t.Fatalf("expected teammate message injected on PreInvocation, got %+v", preResp)
	}

	// 3. PreToolUse & PostToolUse for edit_file
	var toolResp HookResponse
	_ = ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "PreToolUse",
		ToolCall:       &ToolCallPayload{ID: "tc-1", Name: "edit_file", Args: map[string]any{"Path": filepath.Join(repoDir, "a.go")}},
		TranscriptPath: trPath,
	}, &toolResp)
	if toolResp.Decision != "allow" {
		t.Fatalf("expected decision allow, got %+v", toolResp)
	}
	_ = ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "PostToolUse",
		ToolCall:       &ToolCallPayload{ID: "tc-1", Name: "edit_file"},
		TranscriptPath: trPath,
	}, &toolResp)

	// 4. Stop finishes turn
	_ = ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "Stop",
		TranscriptPath: trPath,
	}, &toolResp)

	// 5. Subagent SessionStart binds child thread automatically
	var subResp HookResponse
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-sub-1",
		HookEventName:  "SessionStart",
		Cwd:            repoDir,
	}, &subResp); err != nil {
		t.Fatalf("subagent SessionStart: %v", err)
	}
	subSess, err := store.New(dataDir)
	if err == nil {
		sb, _ := subSess.GetSession("conv-sub-1")
		if sb == nil || sb.ThreadID != "thread_child_1" || sb.ParentConversationID != "conv-1" {
			t.Fatalf("expected subagent bound to thread_child_1, got %+v", sb)
		}
	}

	// 6. Verify superseded turn blocks PreToolUse and PreInvocation
	sr := d.getRuntime("conv-1")
	sr.mu.Lock()
	seq := int64(5)
	sr.binding.ActiveTurnSeq = &seq
	sr.mu.Unlock()
	sr.handleWatchEvent(delta.WatchEvent{Type: "producer.turn", Sequence: 5, Status: "superseded"})

	var denied HookResponse
	_ = ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "PreToolUse",
		ToolCall:       &ToolCallPayload{ID: "tc-2", Name: "run_command"},
	}, &denied)
	if denied.Decision != "deny" {
		t.Fatalf("expected PreToolUse deny after superseded, got %+v", denied)
	}

	var termResp HookResponse
	_ = ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-1",
		HookEventName:  "PreInvocation",
	}, &termResp)
	if termResp.TerminationBehavior != "terminate" {
		t.Fatalf("expected PreInvocation terminate after superseded, got %+v", termResp)
	}

	// Verify outbox flushed records to fake delta append log
	time.Sleep(200 * time.Millisecond)
	logged, err := os.ReadFile(appendLog)
	if err != nil || !strings.Contains(string(logged), `"sessionUpdate":"user_message"`) || !strings.Contains(string(logged), `"state":"idle"`) {
		t.Fatalf("expected user_message and idle in append log, got err=%v content=%s", err, string(logged))
	}

	cancel()
	if err := <-srvErr; err != nil {
		t.Fatalf("daemon Serve exit error: %v", err)
	}
}

func TestDaemonExternalAttachModeLifecycle(t *testing.T) {
	dataDir := t.TempDir()
	workDir := t.TempDir()
	callLog := filepath.Join(t.TempDir(), "calls.log")
	appendLog := filepath.Join(t.TempDir(), "appends.jsonl")

	fakeBin := filepath.Join(t.TempDir(), "delta")
	script := `#!/bin/sh
if [ "$1" = "--json" ]; then
  shift
fi
printf '%s %s %s\n' "$1" "$2" "$3" >> "` + callLog + `"
case "$1 $2" in
  "thread contract")
    echo '{"operation":"contract","min":8,"max":13}'
    exit 0
    ;;
  "thread status")
    echo '{"operation":"status","thread_id":"th_mux_1","url":"https://delta.dev/join/th_mux_1","visibility":"organization","access":{"state":"granted","is_owner":true},"producer":{"source":"antigravity","external_id":"conv-mux-1","next_sequence":1,"turn":null}}'
    exit 0
    ;;
  "thread append")
    shift 2
    THREAD="$1"
    while IFS= read -r line; do
      printf '%s\n' "$line" >> "` + appendLog + `"
      seq=$(printf '%s' "$line" | sed -n 's/.*"sequence":\([0-9]*\).*/\1/p')
      next=$((seq + 1))
      echo "{\"operation\":\"appended\",\"thread_id\":\"$THREAD\",\"sequence\":$seq,\"next_sequence\":$next,\"duplicate\":false,\"version\":\"v1\",\"disposition\":\"recorded\",\"turn_sequence\":null}"
    done
    exit 0
    ;;
  "thread watch")
    echo '{"type":"ready","thread_id":"th_mux_1","producer":{"source":"antigravity","external_id":"conv-mux-1","next_sequence":1,"turn":null}}'
    echo '{"type":"item","item":{"id":"mux_remote_1","kind":"user_message","after_id":null,"turn_id":null,"author":{"user_id":"u2","name":"Collaborator"},"created_at":100,"open":false,"content":{"text":"Check edge cases"}}}'
    echo '{"type":"item","item":{"id":"mux_remote_2","kind":"agent_message","after_id":"mux_remote_1","turn_id":null,"author":{"user_id":"u3","name":"Delta Agent"},"created_at":101,"open":false,"content":{"text":"Follow-up context"}}}'
    echo '{"type":"live"}'
    sleep 5 &
    SPID=$!
    trap "kill $SPID 2>/dev/null; exit 0" TERM INT
    wait $SPID
    exit 0
    ;;
  "thread capture")
    echo '{"ok":true}'
    exit 0
    ;;
  *)
    echo '{"ok":true}'
    exit 0
    ;;
esac
`
	if err := os.WriteFile(fakeBin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	dc, err := delta.NewClient(fakeBin)
	if err != nil {
		t.Fatal(err)
	}

	d, err := New(Config{
		DataDir:     dataDir,
		DeltaClient: dc,
		IdleTTL:     time.Hour,
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	defer d.Shutdown()

	ipc := &IPCClient{
		DataDir: dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   5 * time.Second,
		},
	}
	ctx := context.Background()

	trPath := filepath.Join(t.TempDir(), "transcript.jsonl")
	_ = os.WriteFile(trPath, []byte(`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\nAttach mode task\n</USER_REQUEST>"}`+"\n"), 0644)

	// 1. SessionStart with delta-mux env metadata binds directly to th_mux_1 without thread create/mount.
	var startResp HookResponse
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID:       "conv-mux-1",
		HookEventName:        "SessionStart",
		Cwd:                  workDir,
		TranscriptPath:       trPath,
		ExternalThreadID:     "th_mux_1",
		ExternalWorktreeRef:  "wt_mux_ref_1",
		ExternalMountDir:     workDir,
		ExternalNodeID:       "node_mux_1",
		ExternalManagedMount: true,
	}, &startResp); err != nil {
		t.Fatalf("SessionStart attach mode: %v", err)
	}
	if len(startResp.InjectSteps) != 1 || startResp.InjectSteps[0].SystemMessage == nil {
		t.Fatalf("expected 1 consolidated systemMessage step on SessionStart, got %+v", startResp)
	}
	sysMsg := startResp.InjectSteps[0].SystemMessage
	if !strings.Contains(sysMsg.SystemMessage, "Check edge cases") || !strings.Contains(sysMsg.SystemMessage, "Follow-up context") {
		t.Fatalf("expected both watch remote messages consolidated on SessionStart, got %q", sysMsg.SystemMessage)
	}
	if strings.Index(sysMsg.SystemMessage, "Check edge cases") > strings.Index(sysMsg.SystemMessage, "Follow-up context") {
		t.Fatalf("expected remote messages in chronological order, got %q", sysMsg.SystemMessage)
	}
	if sysMsg.Metadata != nil {
		t.Fatalf("expected nil Metadata on SessionStart InjectSystemMessage (Antigravity proto scrubber panics on map<string,string>), got %+v", sysMsg.Metadata)
	}
	if rawJSON, err := json.Marshal(startResp); err != nil || strings.Contains(string(rawJSON), `"metadata"`) {
		t.Fatalf("expected marshaled SessionStart response without metadata field, err=%v json=%s", err, string(rawJSON))
	}

	// Verify persisted binding and /api/status external mount metadata.
	sb, err := d.store.GetSession("conv-mux-1")
	if err != nil || sb == nil {
		t.Fatalf("expected persisted binding for conv-mux-1, got sb=%+v err=%v", sb, err)
	}
	if sb.ThreadID != "th_mux_1" || sb.CheckoutDir != workDir || sb.CheckoutRef != "wt_mux_ref_1" ||
		!sb.ExternalMount || sb.ExternalManagedBy != "delta-mux" || sb.ExternalNodeID != "node_mux_1" ||
		sb.MountMode != store.MountModeExternal {
		t.Fatalf("unexpected attach-mode binding: %+v", sb)
	}

	var statusResp map[string]any
	if err := ipc.PostJSON(ctx, "/api/status", map[string]any{"conversation_id": "conv-mux-1"}, &statusResp); err != nil {
		t.Fatalf("POST /api/status: %v", err)
	}
	if statusResp["bound"] != true || statusResp["external_mount"] != true || statusResp["managed_by"] != "delta-mux" {
		t.Fatalf("expected external_mount=true managed_by=delta-mux in status, got %+v", statusResp)
	}
	sumMap, _ := statusResp["summary"].(map[string]any)
	if sumMap["external_mount"] != true || sumMap["managed_by"] != "delta-mux" || sumMap["mounted"] != false || sumMap["watching"] != true {
		t.Fatalf("unexpected attach-mode summary: %+v", sumMap)
	}

	// 2. Run PreInvocation, PreToolUse, PostToolUse, and SessionEnd.
	var hookResp HookResponse
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-mux-1",
		HookEventName:  "PreInvocation",
		LastUserInput:  "Implement attach mode",
		TranscriptPath: trPath,
		Cwd:            workDir,
	}, &hookResp); err != nil {
		t.Fatalf("PreInvocation: %v", err)
	}
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-mux-1",
		HookEventName:  "PreToolUse",
		ToolCall:       &ToolCallPayload{ID: "tc-mux-1", Name: "edit_file"},
		TranscriptPath: trPath,
	}, &hookResp); err != nil || hookResp.Decision != "allow" {
		t.Fatalf("PreToolUse: err=%v resp=%+v", err, hookResp)
	}
	var postToolResp HookResponse
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-mux-1",
		HookEventName:  "PostToolUse",
		ToolCall:       &ToolCallPayload{ID: "tc-mux-1", Name: "edit_file"},
		TranscriptPath: trPath,
	}, &postToolResp); err != nil || postToolResp.Decision != "" {
		t.Fatalf("PostToolUse: err=%v resp=%+v (expected empty decision)", err, postToolResp)
	}
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID: "conv-mux-1",
		HookEventName:  "SessionEnd",
		TranscriptPath: trPath,
	}, &hookResp); err != nil {
		t.Fatalf("SessionEnd: %v", err)
	}
	if d.getRuntime("conv-mux-1") != nil {
		t.Fatalf("expected runtime for conv-mux-1 stopped and removed after SessionEnd")
	}

	// Verify transcript events flushed synchronously on SessionEnd.
	appendedBytes, err := os.ReadFile(appendLog)
	if err != nil || !strings.Contains(string(appendedBytes), `"sessionUpdate":"user_message"`) || !strings.Contains(string(appendedBytes), `"state":"idle"`) {
		t.Fatalf("expected user_message and idle flushed on SessionEnd, got err=%v content=%s", err, string(appendedBytes))
	}

	// 3. Second sequential agy session in the same delta-mux worktree binds cleanly without breaking conv-mux-1.
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID:       "conv-mux-2",
		HookEventName:        "SessionStart",
		Cwd:                  workDir,
		ExternalThreadID:     "th_mux_1",
		ExternalWorktreeRef:  "wt_mux_ref_1",
		ExternalMountDir:     workDir,
		ExternalNodeID:       "node_mux_1",
		ExternalManagedMount: true,
	}, &startResp); err != nil {
		t.Fatalf("second SessionStart: %v", err)
	}
	sb2, err := d.store.GetSession("conv-mux-2")
	if err != nil || sb2 == nil || sb2.ThreadID != "th_mux_1" || sb2.ExternalID != "conv-mux-2" || !sb2.ExternalMount {
		t.Fatalf("unexpected second session binding: sb2=%+v err=%v", sb2, err)
	}
	if sb1Again, _ := d.store.GetSession("conv-mux-1"); sb1Again == nil || sb1Again.ThreadID != "th_mux_1" {
		t.Fatalf("first session binding should remain intact, got %+v", sb1Again)
	}

	// 4. Fallback auto-bind on PreInvocation when SessionStart was skipped.
	if err := ipc.PostJSON(ctx, "/api/hook", HookPayload{
		ConversationID:       "conv-mux-3",
		HookEventName:        "PreInvocation",
		LastUserInput:        "Fallback bind turn",
		Cwd:                  workDir,
		ExternalThreadID:     "th_mux_1",
		ExternalWorktreeRef:  "wt_mux_ref_1",
		ExternalMountDir:     workDir,
		ExternalManagedMount: true,
	}, &hookResp); err != nil {
		t.Fatalf("fallback PreInvocation: %v", err)
	}
	sb3, err := d.store.GetSession("conv-mux-3")
	if err != nil || sb3 == nil || sb3.ThreadID != "th_mux_1" || !sb3.ExternalMount {
		t.Fatalf("expected fallback attach binding for conv-mux-3, got sb3=%+v err=%v", sb3, err)
	}

	// Shut down daemon and verify delta CLI call log never invoked thread create, worktree create/attach, or any mount/unmount.
	d.Shutdown()

	callsBytes, err := os.ReadFile(callLog)
	if err != nil {
		t.Fatalf("read call log: %v", err)
	}
	calls := string(callsBytes)
	for _, forbidden := range []string{"thread create", "worktree create", "worktree attach", "thread mount", "worktree mount", "unmount"} {
		if strings.Contains(calls, forbidden) {
			t.Fatalf("attach mode must never invoke %q, call log:\n%s", forbidden, calls)
		}
	}
	for _, required := range []string{"thread watch", "thread append", "thread capture start", "thread capture stop"} {
		if !strings.Contains(calls, required) {
			t.Fatalf("expected %q in attach-mode call log, got:\n%s", required, calls)
		}
	}
}

func TestHealthAPIVersion(t *testing.T) {
	dataDir := t.TempDir()
	d, err := New(Config{DataDir: dataDir, IdleTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Shutdown()

	ipc := &IPCClient{
		DataDir: dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   5 * time.Second,
		},
	}
	hr, ok := ipc.Health(context.Background())
	if !ok || !hr.OK || hr.PID != os.Getpid() || hr.APIVersion != DaemonAPIVersion {
		t.Fatalf("unexpected health response: ok=%v hr=%+v", ok, hr)
	}
}

func TestHelperDaemonProcess(t *testing.T) {
	mode := os.Getenv("GO_TEST_HELPER_DAEMON")
	if mode == "" {
		return
	}
	sockPath := os.Getenv("GO_TEST_HELPER_SOCK")
	if sockPath == "" {
		dataDir := os.Getenv("AGY_DELTA_DATA_DIR")
		sockPath = store.SocketPath(dataDir)
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		os.Exit(2)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if mode == "stale" {
			// Simulate legacy daemon without api_version field.
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "pid": os.Getpid()})
			return
		}
		writeJSON(w, http.StatusOK, HealthResponse{
			OK:         true,
			PID:        os.Getpid(),
			APIVersion: DaemonAPIVersion,
		})
	})

	srv := &http.Server{Handler: mux}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	_ = srv.Serve(ln)
	os.Exit(0)
}

func TestEnsureDaemonReplacesStaleDaemon(t *testing.T) {
	dataDir := t.TempDir()
	ipc := NewIPCClient(dataDir)
	t.Cleanup(func() {
		_ = os.Remove(ipc.SocketPath)
	})

	testBin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// Start a simulated stale daemon process that omits api_version on /health.
	staleCmd := exec.Command(testBin, "-test.run=^TestHelperDaemonProcess$")
	staleCmd.Env = append(os.Environ(),
		"GO_TEST_HELPER_DAEMON=stale",
		"GO_TEST_HELPER_SOCK="+ipc.SocketPath,
	)
	if err := staleCmd.Start(); err != nil {
		t.Fatalf("start stale helper: %v", err)
	}
	stalePID := staleCmd.Process.Pid
	go func() { _ = staleCmd.Wait() }()
	t.Cleanup(func() {
		if IsPIDAlive(stalePID) {
			_ = syscall.Kill(stalePID, syscall.SIGKILL)
		}
	})

	ctx := context.Background()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if hr, ok := ipc.Health(ctx); ok && hr.PID == stalePID {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	hr, ok := ipc.Health(ctx)
	if !ok || hr.PID != stalePID || hr.APIVersion != 0 {
		t.Fatalf("expected stale daemon ready with api_version=0, got ok=%v hr=%+v", ok, hr)
	}

	// Build a wrapper script that EnsureDaemon will launch as `<selfBin> daemon`.
	fakeSelfBin := filepath.Join(t.TempDir(), "fake-agy-delta")
	wrapper := "#!/bin/sh\nexport GO_TEST_HELPER_DAEMON=new\nexec \"" + testBin + "\" -test.run=^TestHelperDaemonProcess$\n"
	if err := os.WriteFile(fakeSelfBin, []byte(wrapper), 0755); err != nil {
		t.Fatal(err)
	}

	if err := ipc.EnsureDaemon(ctx, fakeSelfBin); err != nil {
		t.Fatalf("EnsureDaemon failed to replace stale daemon: %v", err)
	}

	newHR, newOK := ipc.Health(ctx)
	if !newOK || !newHR.OK || newHR.APIVersion != DaemonAPIVersion || newHR.PID == stalePID {
		t.Fatalf("expected upgraded daemon health, got ok=%v hr=%+v (stalePID=%d)", newOK, newHR, stalePID)
	}
	t.Cleanup(func() {
		if newHR.PID > 0 && newHR.PID != os.Getpid() {
			_ = syscall.Kill(newHR.PID, syscall.SIGTERM)
		}
	})

	if IsPIDAlive(stalePID) {
		t.Fatalf("expected stale daemon pid %d to be stopped", stalePID)
	}
}

func TestBuildRemoteInjectStepsChunking(t *testing.T) {
	// 1. Small batch (<= maxInjectStepBytes) consolidates into 1 step in chronological order with nil Metadata.
	smallRows := []remote.RenderedRow{
		{ID: "r1", Text: "first message"},
		{ID: "r2", Text: "second message"},
	}
	smallSteps := buildRemoteInjectSteps(smallRows, "Header line:")
	if len(smallSteps) != 1 || smallSteps[0].SystemMessage == nil {
		t.Fatalf("expected 1 consolidated step, got %+v", smallSteps)
	}
	if smallSteps[0].SystemMessage.Metadata != nil {
		t.Fatalf("expected nil Metadata, got %+v", smallSteps[0].SystemMessage.Metadata)
	}
	gotSmall := smallSteps[0].SystemMessage.SystemMessage
	if !strings.Contains(gotSmall, "Header line:") ||
		strings.Index(gotSmall, "first message") >= strings.Index(gotSmall, "second message") {
		t.Fatalf("expected chronological consolidation with header, got %q", gotSmall)
	}

	// 2. Large multi-row batch (~100 KB) splits into multiple steps each <= maxInjectStepBytes, preserving all rows.
	var largeRows []remote.RenderedRow
	markers := []string{"MARKER_OLDEST", "MARKER_MID_1", "MARKER_MID_2", "MARKER_MID_3", "MARKER_NEWEST"}
	for i, m := range markers {
		txt := m + "\n" + strings.Repeat("x", 22_000) + "_" + string(rune('A'+i))
		largeRows = append(largeRows, remote.RenderedRow{ID: m, Text: txt})
	}
	largeSteps := buildRemoteInjectSteps(largeRows, "Joined thread:")
	if len(largeSteps) < 3 {
		t.Fatalf("expected multiple steps for ~110KB payload, got %d", len(largeSteps))
	}
	var combined strings.Builder
	for i, st := range largeSteps {
		if st.SystemMessage == nil {
			t.Fatalf("step %d missing SystemMessage", i)
		}
		if st.SystemMessage.Metadata != nil {
			t.Fatalf("step %d has non-nil Metadata: %+v", i, st.SystemMessage.Metadata)
		}
		if len(st.SystemMessage.SystemMessage) > maxInjectStepBytes {
			t.Fatalf("step %d exceeds maxInjectStepBytes (%d > %d)", i, len(st.SystemMessage.SystemMessage), maxInjectStepBytes)
		}
		if i > 0 {
			combined.WriteString("\n\n")
		}
		combined.WriteString(st.SystemMessage.SystemMessage)
	}
	joined := combined.String()
	prevIdx := -1
	for _, m := range markers {
		idx := strings.Index(joined, m)
		if idx == -1 {
			t.Fatalf("missing marker %q in chunked output", m)
		}
		if idx <= prevIdx {
			t.Fatalf("marker %q out of order (%d <= %d)", m, idx, prevIdx)
		}
		prevIdx = idx
	}

	// 3. Single oversized row with multi-byte UTF-8 characters + newlines splits into valid UTF-8 chunks <= maxBytes.
	line := strings.Repeat("中", 15) + "\n"
	oversized := strings.Repeat(line, 20)
	maxBytes := 120
	utf8Steps := buildRemoteInjectStepsWithLimit([]remote.RenderedRow{{ID: "big", Text: oversized}}, "", maxBytes)
	if len(utf8Steps) < 2 {
		t.Fatalf("expected multiple UTF-8 chunks, got %d", len(utf8Steps))
	}
	var rebuilt strings.Builder
	for i, st := range utf8Steps {
		chunk := st.SystemMessage.SystemMessage
		if len(chunk) > maxBytes {
			t.Fatalf("chunk %d exceeds maxBytes (%d > %d)", i, len(chunk), maxBytes)
		}
		if !utf8.ValidString(chunk) {
			t.Fatalf("chunk %d is not valid UTF-8: %q", i, chunk)
		}
		rebuilt.WriteString(chunk)
	}
	// Note: newline-aligned split consumes the splitting '\n', so compare ignoring '\n'.
	if strings.ReplaceAll(rebuilt.String(), "\n", "") != strings.ReplaceAll(oversized, "\n", "") {
		t.Fatalf("content lost during UTF-8 splitting")
	}

	// 4. Empty rows with non-empty header returns nil.
	if got := buildRemoteInjectSteps([]remote.RenderedRow{{ID: "empty", Text: "   \n\t "}}, "Header"); got != nil {
		t.Fatalf("expected nil for empty rows, got %+v", got)
	}
}
