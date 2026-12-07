package transcript

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/finleyge/agy-delta/internal/protocol"
)

// ToolCallEntry mirrors a tool call emitted inside an Antigravity PLANNER_RESPONSE step.
type ToolCallEntry struct {
	ID   string         `json:"id,omitempty"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
}

// Step represents one decoded row from Antigravity's transcript JSONL.
type Step struct {
	StepIndex int             `json:"step_index"`
	Source    string          `json:"source"`
	Type      string          `json:"type"`
	Status    string          `json:"status"`
	Model     string          `json:"model,omitempty"`
	Content   string          `json:"content"`
	Thinking  string          `json:"thinking,omitempty"`
	ToolCalls []ToolCallEntry `json:"tool_calls,omitempty"`
}

// ResolvePath prefers transcript_full.jsonl alongside transcript.jsonl when present,
// because transcript.jsonl may have truncated tool outputs (`truncated_fields`).
func ResolvePath(transcriptPath string) string {
	if transcriptPath == "" {
		return ""
	}
	dir := filepath.Dir(transcriptPath)
	base := filepath.Base(transcriptPath)
	if base == "transcript.jsonl" {
		full := filepath.Join(dir, "transcript_full.jsonl")
		if _, err := os.Stat(full); err == nil {
			return full
		}
	}
	return transcriptPath
}

// ReadIncremental reads complete JSONL lines from offset, returning any steps with StepIndex > lastStep
// (or all new steps when lastStep < 0). It stops safely before an incomplete trailing line.
func ReadIncremental(path string, offset int64, lastStep int) (steps []Step, newOffset int64, newLastStep int, err error) {
	resolved := ResolvePath(path)
	if resolved == "" {
		return nil, offset, lastStep, nil
	}
	f, err := os.Open(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, offset, lastStep, nil
		}
		return nil, offset, lastStep, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, offset, lastStep, err
	}
	if info.Size() < offset {
		// File was replaced or truncated; restart scan from 0 while preserving lastStep dedup.
		offset = 0
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, offset, lastStep, err
	}

	reader := bufio.NewReaderSize(f, 256*1024)
	curOffset := offset
	maxStep := lastStep

	for {
		lineBytes, readErr := reader.ReadBytes('\n')
		if len(lineBytes) > 0 && lineBytes[len(lineBytes)-1] == '\n' {
			curOffset += int64(len(lineBytes))
			trimmed := strings.TrimSpace(string(lineBytes))
			if trimmed != "" {
				var st Step
				if uErr := json.Unmarshal([]byte(trimmed), &st); uErr == nil && st.Type != "" {
					if st.StepIndex > maxStep {
						steps = append(steps, st)
						maxStep = st.StepIndex
					}
				}
			}
		} else if readErr == io.EOF {
			// Incomplete trailing line (no newline yet): do not advance curOffset past it.
			break
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return steps, curOffset, maxStep, readErr
		}
	}

	return steps, curOffset, maxStep, nil
}

// ToolTracker correlates Antigravity PLANNER_RESPONSE tool calls with subsequent GENERIC tool result steps.
type ToolTracker struct {
	pending []pendingTool
}

type pendingTool struct {
	id   string
	name string
}

// Enqueue records an open tool call waiting for its GENERIC result step.
func (tt *ToolTracker) Enqueue(id, name string) {
	tt.pending = append(tt.pending, pendingTool{id: id, name: name})
}

// PopNext returns and removes the oldest pending tool call, or ("", "", false) if empty.
func (tt *ToolTracker) PopNext() (id, name string, ok bool) {
	if len(tt.pending) == 0 {
		return "", "", false
	}
	head := tt.pending[0]
	tt.pending = tt.pending[1:]
	return head.id, head.name, true
}

// TranslateSteps converts newly read Antigravity Steps into ACP v2 Updates.
func TranslateSteps(steps []Step, root string, parentExternalID string, tracker *ToolTracker) []protocol.Update {
	if tracker == nil {
		tracker = &ToolTracker{}
	}
	var updates []protocol.Update
	for _, st := range steps {
		switch st.Type {
		case "USER_INPUT":
			text := ExtractUserText(st.Content)
			if text == "" {
				continue
			}
			msgID := fmt.Sprintf("step-%d-user", st.StepIndex)
			updates = append(updates, protocol.NewUserMessage(msgID, text, parentExternalID))

		case "PLANNER_RESPONSE":
			if strings.TrimSpace(st.Thinking) != "" {
				updates = append(updates, protocol.NewAgentThought(
					fmt.Sprintf("step-%d-thought", st.StepIndex),
					strings.TrimSpace(st.Thinking),
				))
			}
			if strings.TrimSpace(st.Content) != "" {
				updates = append(updates, protocol.NewAgentMessage(
					fmt.Sprintf("step-%d-agent", st.StepIndex),
					strings.TrimSpace(st.Content),
				))
			}
			for i, tc := range st.ToolCalls {
				if protocol.IsOmittedTool(tc.Name) {
					continue
				}
				callID := tc.ID
				if callID == "" {
					callID = fmt.Sprintf("step-%d-tool-%d", st.StepIndex, i)
				}
				tracker.Enqueue(callID, tc.Name)
				updates = append(updates, protocol.NewToolCallStart(callID, tc.Name, tc.Args, root))
			}

		case "GENERIC":
			callID, _, ok := tracker.PopNext()
			if !ok {
				continue
			}
			outText, isErr := CleanToolResult(st.Content)
			status := "completed"
			if isErr {
				status = "failed"
			}
			updates = append(updates, protocol.NewToolCallResult(callID, status, outText, outText))
		}
	}
	return updates
}

// ExportSnapshot reads up to maxMessages (default 4096) from transcriptPath and returns
// initial historical ACP updates plus the resulting byte offset and last step index.
func ExportSnapshot(path string, maxMessages int, root string, parentExternalID string) ([]protocol.Update, int64, int, error) {
	if maxMessages <= 0 {
		maxMessages = 4096
	}
	steps, offset, lastStep, err := ReadIncremental(path, 0, -1)
	if err != nil {
		return nil, 0, -1, err
	}
	if len(steps) > maxMessages {
		steps = steps[len(steps)-maxMessages:]
	}
	tracker := &ToolTracker{}
	updates := TranslateSteps(steps, root, parentExternalID, tracker)
	return updates, offset, lastStep, nil
}

var (
	userReqRe    = regexp.MustCompile(`(?s)<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>`)
	metaBlockRe  = regexp.MustCompile(`(?s)<(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>.*?</(?:ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>`)
	genericHdrRe = regexp.MustCompile(`^(?:Created At: [^\n]*\n)?(?:Completed At: [^\n]*\n)?`)
)

// ExtractUserText strips Antigravity wrapper XML tags from USER_INPUT content.
func ExtractUserText(raw string) string {
	matches := userReqRe.FindAllStringSubmatch(raw, -1)
	if len(matches) > 0 {
		var parts []string
		for _, m := range matches {
			t := strings.TrimSpace(m[1])
			if t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n\n")
	}
	cleaned := metaBlockRe.ReplaceAllString(raw, "")
	return strings.TrimSpace(cleaned)
}

// CleanToolResult removes Antigravity's timestamp header from GENERIC step output and detects failure.
func CleanToolResult(raw string) (text string, isError bool) {
	cleaned := genericHdrRe.ReplaceAllString(raw, "")
	cleaned = strings.TrimSpace(cleaned)
	if strings.Contains(cleaned, "Command exited with code ") && !strings.Contains(cleaned, "Command exited with code 0") {
		isError = true
	} else if strings.HasPrefix(cleaned, "FAILED:") || strings.HasPrefix(cleaned, "Error:") {
		isError = true
	}
	return cleaned, isError
}
