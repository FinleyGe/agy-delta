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

// AllTools returns the 25 Delta collaboration and worktree management tools.
func AllTools() []ToolDefinition {
	return []ToolDefinition{
		// Session & Collaboration (13 tools)
		{
			Name:        "delta_status",
			Description: "Inspect Delta binding, sync status, share URL, outbox queue count, and attached worktrees for the current or all conversations.",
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
			Name:        "delta_org_invite",
			Description: "Invite teammates by email to the selected Delta organization.",
			InputSchema: objSchema(map[string]any{
				"emails": strArrayProp("Email addresses to invite to the organization."),
			}, "emails"),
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
			Name:        "delta_sync_remote",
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

		// Worktree Management (10 tools)
		{
			Name:        "delta_worktree_list",
			Description: "List standalone local Delta worktrees or all worktrees attached to a shared Delta thread.",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Optional conversation ID to resolve bound thread."),
				"thread":          strProp("Optional thread ID or URL; omit to list standalone local worktrees."),
			}),
		},
		{
			Name:        "delta_worktree_create",
			Description: "Create a Delta worktree from a Git repository checkout at HEAD or a specific revision.",
			InputSchema: objSchema(map[string]any{
				"repo_dir":        strProp("Path to the Git repository checkout."),
				"revision":        strProp("Optional Git revision (defaults to HEAD)."),
				"organization_id": strProp("Optional Delta organization ID."),
			}, "repo_dir"),
		},
		{
			Name:        "delta_worktree_attach",
			Description: "Attach an existing Delta worktree reference to a thread.",
			InputSchema: objSchema(map[string]any{
				"reference":       strProp("Worktree UUID or reference (optionally with #t=TIMELINE)."),
				"conversation_id": strProp("Optional conversation ID to resolve bound thread."),
				"thread":          strProp("Optional thread ID or URL."),
			}, "reference"),
		},
		{
			Name:        "delta_worktree_detach",
			Description: "Detach a worktree from a thread without deleting local files.",
			InputSchema: objSchema(map[string]any{
				"reference":       strProp("Worktree UUID or reference."),
				"conversation_id": strProp("Optional conversation ID to resolve bound thread."),
				"thread":          strProp("Optional thread ID or URL."),
			}, "reference"),
		},
		{
			Name:        "delta_worktree_mount",
			Description: "Mount a shared worktree into an existing local checkout (--existing-checkout) and keep syncing it.",
			InputSchema: objSchema(map[string]any{
				"reference": strProp("Worktree reference to mount."),
				"directory": strProp("Existing local checkout directory to adopt."),
			}, "reference", "directory"),
		},
		{
			Name:        "delta_worktree_diff",
			Description: "Preview changes and conflicts of merging a source worktree timeline into a destination worktree without modifying files.",
			InputSchema: objSchema(map[string]any{
				"worktree_ref":     strProp("Destination worktree reference."),
				"merge_source_ref": strProp("Source worktree reference to diff."),
				"version":          strProp("Optional exact source history frontier."),
			}, "worktree_ref", "merge_source_ref"),
		},
		{
			Name:        "delta_worktree_merge",
			Description: "Merge a source worktree timeline into a destination worktree.",
			InputSchema: objSchema(map[string]any{
				"source_ref": strProp("Source worktree reference."),
				"dest_ref":   strProp("Destination worktree reference."),
				"version":    strProp("Optional exact source history frontier."),
			}, "source_ref", "dest_ref"),
		},
		{
			Name:        "delta_worktree_separate",
			Description: "Give an existing checkout that shares a Delta worktree binding with another directory its own independent worktree.",
			InputSchema: objSchema(map[string]any{
				"directory": strProp("Existing checkout directory to separate."),
			}, "directory"),
		},
		{
			Name:        "delta_thread_merge",
			Description: "Merge a subthread's worktrees into its parent thread (or parent into direct subthread).",
			InputSchema: objSchema(map[string]any{
				"source_thread": strProp("Source thread ID or reference."),
				"dest_thread":   strProp("Destination thread ID or reference."),
			}, "source_thread", "dest_thread"),
		},
		{
			Name:        "delta_add_files",
			Description: "Explicitly sync files or directories inside a mounted checkout that Delta skipped because Git tracks nothing in their directory.",
			InputSchema: objSchema(map[string]any{
				"work_dir": strProp("Mounted checkout directory."),
				"paths":    strArrayProp("File or directory paths to add."),
				"force":    boolProp("Also add files ignored by .gitignore."),
			}, "work_dir", "paths"),
		},

		// Offline Conflict Recovery (2 tools)
		{
			Name:        "delta_thread_fork",
			Description: "Fork a thread (e.g., to preserve conflicting local changes when reload_required occurs).",
			InputSchema: objSchema(map[string]any{
				"conversation_id":  strProp("Conversation ID (defaults to current conversation)."),
				"thread":           strProp("Optional explicit thread ID or URL."),
				"name":             strProp("Optional name for the forked thread."),
				"subthread":        boolProp("Create as a subthread of the thread."),
				"shared_worktrees": boolProp("Share parent worktrees instead of private forks."),
			}),
		},
		{
			Name:        "delta_thread_discard",
			Description: "Preview or discard rejected offline changes on a Delta thread (use force=true to discard).",
			InputSchema: objSchema(map[string]any{
				"conversation_id": strProp("Conversation ID (defaults to current conversation)."),
				"thread":          strProp("Optional explicit thread ID or URL."),
				"force":           boolProp("Must be true to actually discard changes; false previews only."),
			}),
		},
	}
}
