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
