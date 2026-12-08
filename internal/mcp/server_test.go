package mcp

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

func TestMCPHandshakeListAndToolCall(t *testing.T) {
	dataDir := t.TempDir()
	d, err := daemon.New(daemon.Config{DataDir: dataDir, IdleTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Shutdown()

	ipc := &daemon.IPCClient{
		DataDir: dataDir,
		HTTP: &http.Client{
			Transport: handlerTransport{h: d.Handler()},
			Timeout:   5 * time.Second,
		},
	}
	srv := NewServer(dataDir, "", ipc)

	requests := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"ui://delta/panel.html"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"resources/read","params":{"uri":"ui://delta/missing.html"}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"delta_status","arguments":{"conversation_id":"conv-xyz"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"delta_status","arguments":{"all":true}}}`,
	}, "\n") + "\n"

	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-from-env")

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(requests), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 7 {
		t.Fatalf("expected 7 JSON-RPC responses (notification produces none), got %d:\n%s", len(lines), out.String())
	}

	var initResp struct {
		Result struct {
			ProtocolVersion string         `json:"protocolVersion"`
			Capabilities    map[string]any `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil {
		t.Fatalf("unmarshal initialize: %v", err)
	}
	if initResp.Result.ProtocolVersion != "2025-06-18" {
		t.Fatalf("expected protocolVersion 2025-06-18, got %q", initResp.Result.ProtocolVersion)
	}
	if _, ok := initResp.Result.Capabilities["resources"]; !ok {
		t.Fatalf("expected resources capability in initialize, got %+v", initResp.Result.Capabilities)
	}

	var listResp struct {
		Result struct {
			Tools []ToolDefinition `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listResp.Result.Tools) != 14 {
		t.Fatalf("expected 14 tools, got %d", len(listResp.Result.Tools))
	}
	toolNames := make(map[string]bool, len(listResp.Result.Tools))
	var deltaStatus ToolDefinition
	for _, tool := range listResp.Result.Tools {
		toolNames[tool.Name] = true
		if tool.Name == "delta_status" {
			deltaStatus = tool
		}
	}
	for _, required := range []string{
		"delta_status",
		"delta_auth_status",
		"delta_org_list",
		"delta_org_switch",
		"delta_share",
		"delta_unshare",
		"delta_invite",
		"delta_setup",
		"delta_sync",
		"delta_stop_turn",
		"delta_read_history",
		"delta_join_prepare",
		"delta_thread_fork",
		"delta_thread_discard",
	} {
		if !toolNames[required] {
			t.Fatalf("expected tool %q in tools/list", required)
		}
	}
	for _, removed := range []string{
		"delta_worktree_list",
		"delta_worktree_create",
		"delta_thread_tree",
		"delta_thread_search",
		"delta_thread_archive",
		"delta_thread_unarchive",
		"delta_open",
		"delta_agy_conversations",
		"delta_agy_new_chat",
		"delta_sync_remote",
	} {
		if toolNames[removed] {
			t.Fatalf("expected removed tool %q to be absent from tools/list", removed)
		}
	}
	uiMeta, _ := deltaStatus.Meta["ui"].(map[string]any)
	if uiMeta["resourceUri"] != PanelResourceURI {
		t.Fatalf("expected delta_status _meta.ui.resourceUri=%q, got %+v", PanelResourceURI, deltaStatus.Meta)
	}
	agyMeta, _ := deltaStatus.Meta["com.google.antigravity/ui"].(map[string]any)
	entrypoints, _ := agyMeta["entrypoints"].([]any)
	if len(entrypoints) != 2 {
		t.Fatalf("expected 2 antigravity entrypoints (aux_pane, global), got %+v", agyMeta)
	}

	var resListResp struct {
		Result struct {
			Resources []struct {
				URI      string `json:"uri"`
				MimeType string `json:"mimeType"`
			} `json:"resources"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[2]), &resListResp); err != nil {
		t.Fatalf("unmarshal resources/list: %v", err)
	}
	if len(resListResp.Result.Resources) != 1 || resListResp.Result.Resources[0].URI != PanelResourceURI || resListResp.Result.Resources[0].MimeType != MCPAppMIMEType {
		t.Fatalf("unexpected resources/list: %+v", resListResp)
	}

	var resReadResp struct {
		Result struct {
			Contents []struct {
				URI      string `json:"uri"`
				MimeType string `json:"mimeType"`
				Text     string `json:"text"`
				Meta     struct {
					UI struct {
						PrefersBorder *bool `json:"prefersBorder"`
					} `json:"ui"`
				} `json:"_meta"`
			} `json:"contents"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[3]), &resReadResp); err != nil {
		t.Fatalf("unmarshal resources/read: %v", err)
	}
	if len(resReadResp.Result.Contents) != 1 {
		t.Fatalf("expected 1 resource content, got %+v", resReadResp)
	}
	c := resReadResp.Result.Contents[0]
	if c.URI != PanelResourceURI || c.MimeType != MCPAppMIMEType || !strings.HasPrefix(c.Text, "<!DOCTYPE html>") {
		t.Fatalf("unexpected resource content metadata/html: uri=%q mime=%q len=%d", c.URI, c.MimeType, len(c.Text))
	}
	if strings.Contains(c.Text, "__require") {
		t.Fatalf("embedded panel HTML must not contain unresolved __require")
	}
	if c.Meta.UI.PrefersBorder == nil || *c.Meta.UI.PrefersBorder {
		t.Fatalf("expected _meta.ui.prefersBorder=false, got %+v", c.Meta)
	}

	var errReadResp struct {
		Error *jsonRPCError `json:"error"`
	}
	if err := json.Unmarshal([]byte(lines[4]), &errReadResp); err != nil || errReadResp.Error == nil || errReadResp.Error.Code != -32602 {
		t.Fatalf("expected -32602 for missing resource, got %s", lines[4])
	}

	var callResp struct {
		Result struct {
			IsError           bool           `json:"isError"`
			StructuredContent map[string]any `json:"structuredContent"`
			Content           []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[5]), &callResp); err != nil {
		t.Fatalf("unmarshal tools/call: %v", err)
	}
	if callResp.Result.IsError || !strings.Contains(callResp.Result.Content[0].Text, `"bound": false`) {
		t.Fatalf("unexpected delta_status output: %+v", callResp)
	}
	if stateMap, ok := callResp.Result.StructuredContent["state"].(map[string]any); !ok || stateMap["sessions"] == nil {
		t.Fatalf("expected structuredContent.state.sessions on scoped delta_status, got %+v", callResp.Result.StructuredContent)
	}

	var allResp struct {
		Result struct {
			IsError           bool           `json:"isError"`
			StructuredContent map[string]any `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[6]), &allResp); err != nil {
		t.Fatalf("unmarshal all delta_status: %v", err)
	}
	if allResp.Result.IsError || allResp.Result.StructuredContent["sessions"] == nil {
		t.Fatalf("expected full sessions snapshot when all=true, got %+v", allResp.Result.StructuredContent)
	}
	if _, hasBound := allResp.Result.StructuredContent["bound"]; hasBound {
		t.Fatalf("expected all=true to bypass ANTIGRAVITY_CONVERSATION_ID and return StateSnapshot, got %+v", allResp.Result.StructuredContent)
	}
}
