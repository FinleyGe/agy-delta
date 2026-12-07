package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/finleyge/agy-delta/internal/agy"
	"github.com/finleyge/agy-delta/internal/delta"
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
