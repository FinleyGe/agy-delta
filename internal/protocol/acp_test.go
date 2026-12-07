package protocol

import (
	"encoding/json"
	"testing"
)

func TestRecordMarshalAndSubagentMeta(t *testing.T) {
	turn := int64(2)
	rec := NewRecord(3, &turn, NewUserMessage("msg-1", "Inspect parser", "parent-conv-1"))
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("unmarshal record: %v", err)
	}
	if decoded["schemaVersion"] != float64(1) {
		t.Fatalf("expected schemaVersion 1, got %v", decoded["schemaVersion"])
	}
	if decoded["sequence"] != float64(3) {
		t.Fatalf("expected sequence 3, got %v", decoded["sequence"])
	}
	if decoded["turnSequence"] != float64(2) {
		t.Fatalf("expected turnSequence 2, got %v", decoded["turnSequence"])
	}
	upd := decoded["update"].(map[string]any)
	if upd["sessionUpdate"] != "user_message" {
		t.Fatalf("expected user_message, got %v", upd["sessionUpdate"])
	}
	meta := upd["_meta"].(map[string]any)
	deltaMeta := meta["delta"].(map[string]any)
	sender := deltaMeta["sender"].(map[string]any)
	if sender["external_id"] != "parent-conv-1" {
		t.Fatalf("expected parent-conv-1, got %v", sender["external_id"])
	}
}

func TestToolInfoMappings(t *testing.T) {
	root := "/Users/dev/repo"
	tests := []struct {
		name      string
		input     map[string]any
		wantTitle string
		wantKind  string
	}{
		{
			name:      "read_file",
			input:     map[string]any{"Path": "/Users/dev/repo/internal/main.go"},
			wantTitle: "Read internal/main.go",
			wantKind:  "read",
		},
		{
			name:      "edit_file",
			input:     map[string]any{"Path": "/Users/dev/repo/pkg/a.go"},
			wantTitle: "Edit pkg/a.go",
			wantKind:  "edit",
		},
		{
			name:      "write_file",
			input:     map[string]any{"Path": "/tmp/outside.txt"},
			wantTitle: "Write /tmp/outside.txt",
			wantKind:  "edit",
		},
		{
			name:      "run_command",
			input:     map[string]any{"CommandLine": "go test ./...", "toolSummary": "Run Go tests"},
			wantTitle: "Run Go tests: go test ./...",
			wantKind:  "execute",
		},
		{
			name:      "grep_search",
			input:     map[string]any{"SearchPath": "/Users/dev/repo/internal", "Query": "Marshal"},
			wantTitle: "Search internal `Marshal`",
			wantKind:  "search",
		},
		{
			name:      "search_web",
			input:     map[string]any{"query": "delta cli"},
			wantTitle: `"delta cli"`,
			wantKind:  "fetch",
		},
		{
			name:      "invoke_subagent",
			input:     map[string]any{"Role": "Code Reviewer"},
			wantTitle: "Subagent: Code Reviewer",
			wantKind:  "think",
		},
		{
			name:      "custom_mcp_tool",
			input:     map[string]any{},
			wantTitle: "custom_mcp_tool",
			wantKind:  "other",
		},
	}

	for _, tc := range tests {
		title, kind := ToolInfo(tc.name, tc.input, root)
		if title != tc.wantTitle || kind != tc.wantKind {
			t.Errorf("ToolInfo(%q) = (%q, %q), want (%q, %q)", tc.name, title, kind, tc.wantTitle, tc.wantKind)
		}
	}
}

func TestIsWriteAndOmittedTools(t *testing.T) {
	for _, w := range []string{"edit_file", "write_file", "run_command", "replace_file_content"} {
		if !IsWriteTool(w) {
			t.Errorf("expected %q to be a write tool", w)
		}
	}
	if IsWriteTool("read_file") {
		t.Errorf("read_file should not be a write tool")
	}
	if !IsOmittedTool("exit_plan_mode") || !IsOmittedTool("enter_plan_mode") {
		t.Errorf("plan mode tools should be omitted")
	}
	if IsOmittedTool("run_command") {
		t.Errorf("run_command should not be omitted")
	}
}
