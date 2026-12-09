package agy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestGetConversation(t *testing.T) {
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/product.v1.ConversationService/GetConversation" {
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Body:       io.NopCloser(strings.NewReader("not found")),
				}, nil
			}
			if r.Header.Get("x-antigravity-csrf-token") != "secret-csrf" {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Body:       io.NopCloser(strings.NewReader("unauthorized")),
				}, nil
			}
			if r.Header.Get("Connect-Protocol-Version") != "1" {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(strings.NewReader("missing protocol header")),
				}, nil
			}
			var req map[string]string
			_ = json.NewDecoder(r.Body).Decode(&req)
			respObj := map[string]any{
				"id": req["conversationId"],
				"metadata": map[string]any{
					"parentConversationId": "parent-conv-99",
					"projectId":            "proj-1",
				},
				"annotations": map[string]any{
					"title":    "Fix Delta Sync",
					"archived": false,
				},
				"state": map[string]any{
					"runState": "RUN_STATE_RUNNING",
				},
			}
			b, _ := json.Marshal(respObj)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(string(b))),
			}, nil
		}),
	}

	c := &Client{
		Address:    "127.0.0.1:43210",
		CSRFToken:  "secret-csrf",
		HTTPClient: hc,
	}
	conv, err := c.GetConversation(context.Background(), "child-conv-1")
	if err != nil {
		t.Fatalf("GetConversation: %v", err)
	}
	if conv.ID != "child-conv-1" || conv.Metadata.ParentConversationID != "parent-conv-99" || conv.State.RunState != "RUN_STATE_RUNNING" {
		t.Fatalf("unexpected conversation: %+v", conv)
	}
}

func TestNewClientAndNotFound(t *testing.T) {
	if got := NewClient("", "tok"); got != nil {
		t.Fatalf("expected nil client for empty addr, got %+v", got)
	}
	if got := NewClient("127.0.0.1:1234", "  "); got != nil {
		t.Fatalf("expected nil client for empty token, got %+v", got)
	}
	valid := NewClient(" 127.0.0.1:1234 ", " tok ")
	if valid == nil || valid.Address != "127.0.0.1:1234" || valid.CSRFToken != "tok" {
		t.Fatalf("unexpected NewClient result: %+v", valid)
	}

	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{name: "http 404", status: http.StatusNotFound, body: `{"message":"not found"}`},
		{name: "connect not_found code", status: http.StatusInternalServerError, body: `{"code":"not_found","message":"trajectory not found"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{
				Address:   "127.0.0.1:43210",
				CSRFToken: "tok",
				HTTPClient: &http.Client{
					Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						return &http.Response{
							StatusCode: tc.status,
							Body:       io.NopCloser(strings.NewReader(tc.body)),
						}, nil
					}),
				},
			}
			_, err := c.GetConversation(context.Background(), "btw-conv-1")
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("expected ErrNotFound, got %v", err)
			}
		})
	}
}

func TestConversationDBStatus(t *testing.T) {
	appData := t.TempDir()
	convDir := filepath.Join(appData, "conversations")
	if err := os.MkdirAll(convDir, 0o755); err != nil {
		t.Fatal(err)
	}

	mainID := "main-conv-1"
	btwID := "btw-conv-2"
	mainTranscript := filepath.Join(appData, "brain", mainID, ".system_generated", "logs", "transcript_full.jsonl")
	btwTranscript := filepath.Join(appData, "brain", btwID, ".system_generated", "logs", "transcript_full.jsonl")
	for _, p := range []string{mainTranscript, btwTranscript} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(convDir, mainID+".db"), []byte("sqlite"), 0o644); err != nil {
		t.Fatal(err)
	}

	hasDir, exists := ConversationDBStatus(mainTranscript, mainID)
	if !hasDir || !exists {
		t.Fatalf("expected main conv to have db: hasDir=%v exists=%v", hasDir, exists)
	}

	hasDir, exists = ConversationDBStatus(btwTranscript, btwID)
	if !hasDir || exists {
		t.Fatalf("expected btw conv to have convDir but no db: hasDir=%v exists=%v", hasDir, exists)
	}

	hasDir, exists = ConversationDBStatus(filepath.Join(t.TempDir(), "other", "transcript.jsonl"), "some-id")
	if hasDir || exists {
		t.Fatalf("expected non-brain path to return false, false: hasDir=%v exists=%v", hasDir, exists)
	}
}
