package transcript

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/finleyge/agy-delta/internal/protocol"
)

func TestIncrementalTranscriptAndTranslation(t *testing.T) {
	dir := t.TempDir()
	compactPath := filepath.Join(dir, "transcript.jsonl")
	fullPath := filepath.Join(dir, "transcript_full.jsonl")

	// Write empty compact file and real entries into transcript_full.jsonl to test ResolvePath preference.
	if err := os.WriteFile(compactPath, []byte(""), 0644); err != nil {
		t.Fatal(err)
	}

	line0 := `{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\nFix the bug\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>"}` + "\n"
	line1 := `{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","thinking":"Let me read main.go","content":"Reading main.go now.","tool_calls":[{"name":"read_file","args":{"Path":"/repo/main.go"}}]}` + "\n"
	line2 := `{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","content":"Created At: 2026-12-07\nCompleted At: 2026-12-07\npackage main"}` + "\n"

	if err := os.WriteFile(fullPath, []byte(line0+line1), 0644); err != nil {
		t.Fatal(err)
	}
	// Append an incomplete partial line that must NOT advance offset
	f, err := os.OpenFile(fullPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"step_index":2,"type":"GENERIC"`)
	_ = f.Close()

	steps, offset, lastStep, err := ReadIncremental(compactPath, 0, -1)
	if err != nil {
		t.Fatalf("ReadIncremental: %v", err)
	}
	if len(steps) != 2 || lastStep != 1 {
		t.Fatalf("expected 2 steps (lastStep=1), got %d (lastStep=%d)", len(steps), lastStep)
	}
	if offset != int64(len(line0)+len(line1)) {
		t.Fatalf("offset = %d, want %d (must stop before partial line)", offset, len(line0)+len(line1))
	}

	tracker := &ToolTracker{}
	updates := TranslateSteps(steps, "/repo", "", tracker)
	// Expected: user_message, agent_thought, agent_message, tool_call_update(in_progress)
	if len(updates) != 4 {
		t.Fatalf("expected 4 updates, got %d: %+v", len(updates), updates)
	}
	if um, ok := updates[0].(protocol.UserMessageUpdate); !ok || um.Content[0].Text != "Fix the bug" {
		t.Fatalf("unexpected user update: %+v", updates[0])
	}
	if tc, ok := updates[3].(protocol.ToolCallUpdate); !ok || tc.Title != "Read main.go" || tc.Kind != "read" || tc.Status != "in_progress" {
		t.Fatalf("unexpected tool start update: %+v", updates[3])
	}

	// Replace partial line with complete line2 and read incrementally
	if err := os.WriteFile(fullPath, []byte(line0+line1+line2), 0644); err != nil {
		t.Fatal(err)
	}
	steps2, offset2, lastStep2, err := ReadIncremental(compactPath, offset, lastStep)
	if err != nil {
		t.Fatalf("ReadIncremental #2: %v", err)
	}
	if len(steps2) != 1 || lastStep2 != 2 || offset2 <= offset {
		t.Fatalf("expected 1 new step, got %d (lastStep=%d, offset2=%d)", len(steps2), lastStep2, offset2)
	}
	updates2 := TranslateSteps(steps2, "/repo", "", tracker)
	if len(updates2) != 1 {
		t.Fatalf("expected 1 tool result update, got %d", len(updates2))
	}
	res, ok := updates2[0].(protocol.ToolCallUpdate)
	if !ok || res.Status != "completed" || res.ToolCallID != "step-1-tool-0" {
		t.Fatalf("unexpected tool result: %+v", updates2[0])
	}
	raw, _ := json.Marshal(res)
	if !strings.Contains(string(raw), "package main") {
		t.Fatalf("expected cleaned tool output in JSON: %s", string(raw))
	}
}

func TestCleanToolResultFailureDetection(t *testing.T) {
	txt, isErr := CleanToolResult("Created At: x\nCompleted At: y\nCommand exited with code 1.\n\nboom")
	if !isErr || !strings.Contains(txt, "boom") {
		t.Fatalf("expected error=true and cleaned body, got (%q, %v)", txt, isErr)
	}
	txt2, isErr2 := CleanToolResult("Command exited with code 0.\nok")
	if isErr2 || !strings.Contains(txt2, "ok") {
		t.Fatalf("expected error=false for exit code 0, got (%q, %v)", txt2, isErr2)
	}
}
