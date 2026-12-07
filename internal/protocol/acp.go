package protocol

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

// SchemaVersion is the Delta thread append record schema version.
const SchemaVersion = 1

// Update represents an ACP v2 sessionUpdate payload.
type Update = any

// Record is a single schema-1 JSONL record consumed by `delta thread append`.
type Record struct {
	SchemaVersion int    `json:"schemaVersion"`
	Sequence      int64  `json:"sequence"`
	TurnSequence  *int64 `json:"turnSequence,omitempty"`
	Update        Update `json:"update"`
}

// NewRecord constructs a schema-1 Record with an optional turnSequence.
func NewRecord(seq int64, turnSeq *int64, update any) Record {
	return Record{
		SchemaVersion: SchemaVersion,
		Sequence:      seq,
		TurnSequence:  turnSeq,
		Update:        update,
	}
}

// ContentBlock represents an ACP v2 content block inside a message or tool content entry.
type ContentBlock struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Data     string `json:"data,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	URI      string `json:"uri,omitempty"`
	Name     string `json:"name,omitempty"`
}

// TextBlock creates a text ContentBlock.
func TextBlock(text string) ContentBlock {
	return ContentBlock{Type: "text", Text: text}
}

// SenderMeta identifies the parent producer when recording a child subagent prompt.
type SenderMeta struct {
	Delta struct {
		Sender struct {
			ExternalID string `json:"external_id"`
		} `json:"sender"`
	} `json:"delta"`
}

// NewSenderMeta constructs _meta for subagent user_message attribution.
func NewSenderMeta(parentExternalID string) *SenderMeta {
	if parentExternalID == "" {
		return nil
	}
	var m SenderMeta
	m.Delta.Sender.ExternalID = parentExternalID
	return &m
}

// UserMessageUpdate records a user prompt or subagent prompt in Delta.
type UserMessageUpdate struct {
	SessionUpdate string         `json:"sessionUpdate"`
	MessageID     string         `json:"messageId"`
	Content       []ContentBlock `json:"content"`
	Meta          *SenderMeta    `json:"_meta,omitempty"`
}

// NewUserMessage constructs a user_message ACP update.
func NewUserMessage(messageID, text string, parentExternalID string) UserMessageUpdate {
	return UserMessageUpdate{
		SessionUpdate: "user_message",
		MessageID:     messageID,
		Content:       []ContentBlock{TextBlock(text)},
		Meta:          NewSenderMeta(parentExternalID),
	}
}

// AgentMessageUpdate records an assistant response message.
type AgentMessageUpdate struct {
	SessionUpdate string         `json:"sessionUpdate"`
	MessageID     string         `json:"messageId"`
	Content       []ContentBlock `json:"content"`
}

// NewAgentMessage constructs an agent_message ACP update.
func NewAgentMessage(messageID, text string) AgentMessageUpdate {
	return AgentMessageUpdate{
		SessionUpdate: "agent_message",
		MessageID:     messageID,
		Content:       []ContentBlock{TextBlock(text)},
	}
}

// AgentThoughtUpdate records model reasoning/thinking.
type AgentThoughtUpdate struct {
	SessionUpdate string         `json:"sessionUpdate"`
	MessageID     string         `json:"messageId"`
	Content       []ContentBlock `json:"content"`
}

// NewAgentThought constructs an agent_thought ACP update.
func NewAgentThought(messageID, thinking string) AgentThoughtUpdate {
	return AgentThoughtUpdate{
		SessionUpdate: "agent_thought",
		MessageID:     messageID,
		Content:       []ContentBlock{TextBlock(thinking)},
	}
}

// ToolContentEntry wraps content or diff blocks inside a ToolCallUpdate.
type ToolContentEntry struct {
	Type    string        `json:"type"`
	Content *ContentBlock `json:"content,omitempty"`
}

// ToolTextContent wraps text output in the ACP tool_call_update content schema.
func ToolTextContent(text string) []ToolContentEntry {
	if text == "" {
		return nil
	}
	b := TextBlock(text)
	return []ToolContentEntry{{Type: "content", Content: &b}}
}

// ToolCallUpdate records tool invocation start, progress, or completion.
type ToolCallUpdate struct {
	SessionUpdate string             `json:"sessionUpdate"`
	ToolCallID    string             `json:"toolCallId"`
	Name          string             `json:"name,omitempty"`
	Title         string             `json:"title,omitempty"`
	Kind          string             `json:"kind,omitempty"`
	Status        string             `json:"status,omitempty"`
	RawInput      any                `json:"rawInput,omitempty"`
	RawOutput     any                `json:"rawOutput,omitempty"`
	Content       []ToolContentEntry `json:"content,omitempty"`
}

// NewToolCallStart constructs an in_progress tool_call_update.
func NewToolCallStart(toolCallID, name string, input map[string]any, root string) ToolCallUpdate {
	title, kind := ToolInfo(name, input, root)
	if input == nil {
		input = map[string]any{}
	}
	return ToolCallUpdate{
		SessionUpdate: "tool_call_update",
		ToolCallID:    toolCallID,
		Name:          name,
		Title:         title,
		Kind:          kind,
		Status:        "in_progress",
		RawInput:      input,
	}
}

// NewToolCallResult constructs a completed or failed tool_call_update.
func NewToolCallResult(toolCallID string, status string, outputText string, rawOutput any) ToolCallUpdate {
	if status == "" {
		status = "completed"
	}
	u := ToolCallUpdate{
		SessionUpdate: "tool_call_update",
		ToolCallID:    toolCallID,
		Status:        status,
		RawOutput:     rawOutput,
	}
	if outputText != "" {
		u.Content = ToolTextContent(outputText)
	}
	return u
}

// StateUpdate starts/ends a live turn ("running" / "idle") or records historical state.
type StateUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	State         string `json:"state"`
}

// NewStateUpdate constructs a state_update record.
func NewStateUpdate(state string) StateUpdate {
	return StateUpdate{
		SessionUpdate: "state_update",
		State:         state,
	}
}

// SessionInfoUpdate sets the Delta thread's title.
type SessionInfoUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	Title         string `json:"title"`
}

// NewSessionInfoUpdate constructs a session_info_update record.
func NewSessionInfoUpdate(title string) SessionInfoUpdate {
	return SessionInfoUpdate{
		SessionUpdate: "session_info_update",
		Title:         title,
	}
}

// RawUpdate wraps an arbitrary pre-serialized ACP update object (for outbox replay).
type RawUpdate struct {
	raw json.RawMessage
}

// MarshalJSON implements json.Marshaler.
func (r RawUpdate) MarshalJSON() ([]byte, error) {
	return r.raw, nil
}

// ToolInfo maps an Antigravity tool name and input arguments to an ACP title and kind.
// Paths inside root are rendered relative to root.
func ToolInfo(name string, input map[string]any, root string) (title, kind string) {
	str := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := input[k].(string); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}
	relPath := func(keys ...string) string {
		p := str(keys...)
		if p == "" {
			return ""
		}
		if r := relativePath(p, root); r != "" {
			return r
		}
		return p
	}
	clean := func(t, k string) (string, string) {
		return strings.Join(strings.Fields(t), " "), k
	}

	switch name {
	case "read_file", "view_file", "view_file_outline", "view_code_item":
		p := relPath("Path", "AbsolutePath", "file_path", "path")
		if p == "" {
			return clean("Read File", "read")
		}
		return clean("Read "+p, "read")
	case "edit_file", "replace_file_content", "multi_replace_file_content":
		p := relPath("Path", "TargetFile", "file_path", "path")
		if p == "" {
			return clean("Edit", "edit")
		}
		return clean("Edit "+p, "edit")
	case "write_file", "write_to_file":
		p := relPath("Path", "TargetFile", "file_path", "path")
		if p == "" {
			return clean("Write", "edit")
		}
		return clean("Write "+p, "edit")
	case "run_command":
		if summary := str("toolSummary"); summary != "" {
			if cmd := str("CommandLine", "command"); cmd != "" {
				return clean(fmt.Sprintf("%s: %s", summary, cmd), "execute")
			}
			return clean(summary, "execute")
		}
		if cmd := str("CommandLine", "command"); cmd != "" {
			return clean(cmd, "execute")
		}
		return clean("Terminal", "execute")
	case "grep_search", "find_by_name", "list_dir":
		target := relPath("SearchPath", "SearchDirectory", "DirectoryPath", "path")
		query := str("Query", "Pattern", "pattern", "query")
		var parts []string
		switch name {
		case "grep_search":
			parts = append(parts, "Search")
		case "find_by_name":
			parts = append(parts, "Find")
		default:
			parts = append(parts, "List")
		}
		if target != "" {
			parts = append(parts, target)
		}
		if query != "" {
			parts = append(parts, "`"+query+"`")
		}
		return clean(strings.Join(parts, " "), "search")
	case "search_web":
		q := str("query")
		if q != "" {
			return clean(fmt.Sprintf("%q", q), "fetch")
		}
		return clean("Web Search", "fetch")
	case "read_url_content":
		if u := str("Url", "url"); u != "" {
			return clean("Fetch "+u, "fetch")
		}
		return clean("Fetch URL", "fetch")
	case "invoke_subagent":
		if role := str("Role"); role != "" {
			return clean("Subagent: "+role, "think")
		}
		return clean("Subagent", "think")
	case "update_steps":
		return clean("Update checklist", "think")
	default:
		if name == "" {
			return clean("Unknown Tool", "other")
		}
		return clean(name, "other")
	}
}

// IsWriteTool reports whether the Antigravity tool may modify files in the checkout,
// requiring `delta thread capture start/stop`.
func IsWriteTool(name string) bool {
	switch name {
	case "edit_file", "write_file", "write_to_file",
		"replace_file_content", "multi_replace_file_content",
		"run_command":
		return true
	default:
		return false
	}
}

// IsOmittedTool reports whether calls to the named tool should be omitted from Delta transcripts.
func IsOmittedTool(name string) bool {
	if name == "exit_plan_mode" || name == "enter_plan_mode" {
		return true
	}
	return false
}

func relativePath(path, root string) string {
	if root == "" || path == "" {
		return ""
	}
	cleanRoot := filepath.Clean(root)
	cleanPath := filepath.Clean(path)
	if cleanPath == cleanRoot {
		return "."
	}
	prefix := cleanRoot + string(filepath.Separator)
	if strings.HasPrefix(cleanPath, prefix) {
		return filepath.ToSlash(strings.TrimPrefix(cleanPath, prefix))
	}
	return ""
}
