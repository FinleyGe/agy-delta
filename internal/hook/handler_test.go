package hook

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
)

type handlerTransport struct {
	h http.Handler
}

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestHookRunAgainstDaemonAndFailOpen(t *testing.T) {
	// 1. Fail-open when daemon binary path is invalid and socket unreachable.
	var out bytes.Buffer
	err := Run(context.Background(), "PreToolUse", strings.NewReader(`{"conversationId":"c1","hookEventName":"PreToolUse"}`), &out, t.TempDir(), "/nonexistent/agy-delta-bin")
	if err != nil {
		t.Fatalf("Run returned unexpected error: %v", err)
	}
	if strings.TrimSpace(out.String()) != `{"decision":"allow"}` {
		t.Fatalf("expected PreToolUse fail-open {\"decision\":\"allow\"}, got %q", out.String())
	}

	out.Reset()
	err = Run(context.Background(), "PostToolUse", strings.NewReader(`{"conversationId":"c1","hookEventName":"PostToolUse"}`), &out, t.TempDir(), "/nonexistent/agy-delta-bin")
	if err != nil {
		t.Fatalf("Run PostToolUse returned unexpected error: %v", err)
	}
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("expected PostToolUse fail-open {}, got %q", out.String())
	}

	// 2. Round-trip against a real Daemon handler.
	dataDir := t.TempDir()
	d, err := daemon.New(daemon.Config{DataDir: dataDir, IdleTTL: time.Hour})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	defer d.Shutdown()

	ipc := &daemon.IPCClient{
		DataDir: dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   3 * time.Second,
		},
	}

	out.Reset()
	err = RunWithClient(context.Background(), "SessionStart", strings.NewReader(`{"conversationId":"untracked","hookEventName":"SessionStart","cwd":"/tmp"}`), &out, dataDir, "", ipc, false)
	if err != nil {
		t.Fatalf("RunWithClient: %v", err)
	}
	var resp daemon.HookResponse
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON from hook: %v (%s)", err, out.String())
	}

	out.Reset()
	err = RunWithClient(context.Background(), "PreToolUse", strings.NewReader(`{"conversationId":"untracked","hookEventName":"PreToolUse","toolCall":{"id":"tc-1","name":"read_file","args":{}}}`), &out, dataDir, "", ipc, false)
	if err != nil {
		t.Fatalf("RunWithClient PreToolUse: %v", err)
	}
	var preResp daemon.HookResponse
	if err := json.Unmarshal(out.Bytes(), &preResp); err != nil {
		t.Fatalf("invalid JSON from PreToolUse hook: %v (%s)", err, out.String())
	}
	if preResp.Decision != "allow" {
		t.Fatalf("expected untracked PreToolUse decision allow, got %+v (%s)", preResp, out.String())
	}
}

func TestHookForwardsDeltaMuxAttachEnv(t *testing.T) {
	var got daemon.HookPayload
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode hook payload: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})
	ipc := &daemon.IPCClient{
		DataDir: t.TempDir(),
		HTTP: &http.Client{
			Transport: handlerTransport{h: handler},
			Timeout:   3 * time.Second,
		},
	}

	t.Setenv("WT_THREAD_ID", "th_mux_env_1")
	t.Setenv("WT_WORKTREE_REF", "wt_ref_env_1")
	t.Setenv("WT_DIR", "/tmp/delta-mux-wt")
	t.Setenv("DELTA_MUX_NODE_ID", "node_env_1")
	t.Setenv("DELTA_MUX_MANAGED_MOUNT", "1")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:56341")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "csrf-tok-1")

	var out bytes.Buffer
	err := RunWithClient(context.Background(), "SessionStart", strings.NewReader(`{"conversationId":"conv-mux-1","hookEventName":"SessionStart","cwd":"/tmp/delta-mux-wt"}`), &out, t.TempDir(), "", ipc, false)
	if err != nil {
		t.Fatalf("RunWithClient: %v", err)
	}
	if got.ExternalThreadID != "th_mux_env_1" ||
		got.ExternalWorktreeRef != "wt_ref_env_1" ||
		got.ExternalMountDir != "/tmp/delta-mux-wt" ||
		got.ExternalNodeID != "node_env_1" ||
		!got.ExternalManagedMount ||
		got.AgyLSAddress != "127.0.0.1:56341" ||
		got.AgyCSRFToken != "csrf-tok-1" {
		t.Fatalf("expected delta-mux attach and agy LS fields forwarded, got %+v", got)
	}

	// When DELTA_MUX_MANAGED_MOUNT is unset/0, ExternalManagedMount must remain false.
	got = daemon.HookPayload{}
	t.Setenv("DELTA_MUX_MANAGED_MOUNT", "0")
	out.Reset()
	err = RunWithClient(context.Background(), "SessionStart", strings.NewReader(`{"conversationId":"conv-mux-2","hookEventName":"SessionStart"}`), &out, t.TempDir(), "", ipc, false)
	if err != nil {
		t.Fatalf("RunWithClient unmanaged: %v", err)
	}
	if got.ExternalManagedMount {
		t.Fatalf("expected ExternalManagedMount=false when DELTA_MUX_MANAGED_MOUNT=0, got %+v", got)
	}
}

func TestHookStripsSystemMessageMetadataAndPostToolUseDecision(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p daemon.HookPayload
		_ = json.NewDecoder(r.Body).Decode(&p)
		w.Header().Set("Content-Type", "application/json")
		if p.HookEventName == "PostToolUse" {
			_, _ = w.Write([]byte(`{"decision":"allow"}`))
			return
		}
		_, _ = w.Write([]byte(`{"injectSteps":[{"systemMessage":{"systemMessage":"hello","metadata":{"user_markdown":"banner"}}}]}`))
	})
	ipc := &daemon.IPCClient{
		DataDir: t.TempDir(),
		HTTP: &http.Client{
			Transport: handlerTransport{h: handler},
			Timeout:   3 * time.Second,
		},
	}

	var out bytes.Buffer
	if err := RunWithClient(context.Background(), "SessionStart", strings.NewReader(`{"conversationId":"c-meta","hookEventName":"SessionStart"}`), &out, t.TempDir(), "", ipc, false); err != nil {
		t.Fatalf("SessionStart RunWithClient: %v", err)
	}
	if strings.Contains(out.String(), `"metadata"`) || !strings.Contains(out.String(), `"hello"`) {
		t.Fatalf("expected metadata stripped and systemMessage preserved, got %s", out.String())
	}

	out.Reset()
	if err := RunWithClient(context.Background(), "PostToolUse", strings.NewReader(`{"conversationId":"c-meta","hookEventName":"PostToolUse"}`), &out, t.TempDir(), "", ipc, false); err != nil {
		t.Fatalf("PostToolUse RunWithClient: %v", err)
	}
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("expected PostToolUse response {}, got %q", out.String())
	}
}
