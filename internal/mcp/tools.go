package mcp

// ToolDefinition describes one MCP tool exposed in tools/list.
type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

func objSchema(props map[string]any, required ...string) map[string]any {
	s := map[string]any{
		"type":       "object",
		"properties": props,
	}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func strProp(desc string) map[string]any {
	return map[string]any{"type": "string", "description": desc}
}

func boolProp(desc string) map[string]any {
	return map[string]any{"type": "boolean", "description": desc}
}

func strArrayProp(desc string) map[string]any {
	return map[string]any{
		"type":        "array",
		"items":       map[string]any{"type": "string"},
		"description": desc,
	}
}

// AllTools returns the 14 session-focused Delta collaboration and recovery tools.
func AllTools() []ToolDefinition {
	return []ToolDefinition{
		// Session & Collaboration (12 tools)
		{
			Name:        "delta_status",
			Description: "Inspect Delta binding, sync status, share URL, external mount status, and outbox queue count for the current or all conversations.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Optional Antigravity conversation ID (defaults to ANTIGRAVITY_CONVERSATION_ID)."),
				"all":             boolProp("When true, return full daemon state across all conversations."),
			}),
			Meta: map[string]any{
				"ui": map[string]any{
					"resourceUri": PanelResourceURI,
				},
				"ui/resourceUri": PanelResourceURI,
				"com.google.antigravity/ui": map[string]any{
					"entrypoints": []map[string]any{
						{"type": "aux_pane", "title": "Delta"},
						{"type": "global", "title": "Delta"},
					},
				},
			},
		},
		{
			Name:        "delta_auth_status",
			Description: "Check whether the Delta CLI is signed in and ready.",
			InputSchema: objSchema(map[string]any{}),
		},
		{
			Name:        "delta_org_list",
			Description: "List Delta organizations/teams available to the signed-in account.",
			InputSchema: objSchema(map[string]any{}),
		},
		{
			Name:        "delta_org_switch",
			Description: "Switch the active Delta organization/team.",
			InputSchema: objSchema(map[string]any{
				"organization_id": strProp("Target Delta organization ID."),
			}, "organization_id"),
		},
		{
			Name:        "delta_share",
			Description: "Share the current conversation and its Git checkout to Delta (team-wide, private sync, or specific email invitations). Always confirm audience with the user first.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"cwd":             strProp("Git checkout directory for this session."),
				"transcript_path": strProp("Optional path to Antigravity transcript.jsonl."),
				"visibility":      strProp("Audience: 'organization' or 'private' (default 'organization')."),
				"emails":          strArrayProp("Optional specific teammate emails to invite privately."),
				"organization_id": strProp("Optional Delta organization ID."),
				"title":           strProp("Optional thread title."),
			}, "cwd"),
		},
		{
			Name:        "delta_unshare",
			Description: "Make a shared Delta thread private while keeping syncing and explicitly invited people.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
			}),
		},
		{
			Name:        "delta_invite",
			Description: "Invite teammates by email to a Delta thread.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
				"emails":          strArrayProp("Email addresses to invite."),
			}, "emails"),
		},
		{
			Name:        "delta_join_prepare",
			Description: "Mount a shared Delta thread's worktrees on disk and register a pending join so opening that directory in agy CLI or Antigravity Desktop automatically binds the session.",
			InputSchema: objSchema(map[string]any{
				"link":  strProp("Delta share link or thread ID (e.g., https://delta.dev/join/thread_...)."),
				"owner": strProp("Optional stable mount owner ID."),
			}, "link"),
		},
		{
			Name:        "delta_setup",
			Description: "Configure repository automatic Delta syncing policy in .delta/settings.json (excluded via .git/info/exclude).",
			InputSchema: objSchema(map[string]any{
				"cwd":             strProp("Git repository directory."),
				"mode":            strProp("Sync mode: 'manual', 'private', or 'organization'."),
				"organization_id": strProp("Optional Delta organization ID for automatic sync."),
			}, "cwd", "mode"),
		},
		{
			Name:        "delta_sync",
			Description: "Fetch any unread remote teammate messages or comments and trigger an immediate outbox flush.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
			}),
		},
		{
			Name:        "delta_stop_turn",
			Description: "Stop the currently running turn on a Delta thread without starting another.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
			}),
		},
		{
			Name:        "delta_read_history",
			Description: "Read older transcript messages, prose, comments, or highlights from a Delta thread (`delta thread show`).",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
				"format":          strProp("Output format: 'messages', 'prose', 'comments', or 'highlights' (default 'messages')."),
				"messages":        strProp("Optional message range such as '1-20' or '21-40'."),
			}),
		},

		// Offline Conflict Recovery (2 tools for reload_required recovery)
		{
			Name:        "delta_thread_fork",
			Description: "Fork a thread to preserve conflicting local changes when reload_required occurs.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
				"name":            strProp("Optional name for the forked thread."),
			}),
		},
		{
			Name:        "delta_thread_discard",
			Description: "Preview or discard rejected offline changes on a Delta thread after reload_required (use force=true to discard and resume syncing).",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
				"force":           boolProp("Must be true to actually discard changes; false previews only."),
			}),
		},
	}
}
