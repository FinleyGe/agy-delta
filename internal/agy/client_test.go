package agy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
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
