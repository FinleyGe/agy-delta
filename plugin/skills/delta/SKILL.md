---
name: delta
description: >-
  Share Antigravity conversations and Git checkouts via Delta, join shared threads,
  configure automatic repository syncing, manage teams/organizations, and inspect,
  attach, diff, merge, or separate Delta worktrees. Activate when the user invokes
  /delta or asks to share, join, sync, or manage Delta threads or worktrees.
---

# Delta Collaboration & Worktree Skill (`/delta`)

Use this skill whenever the user invokes `/delta` or asks to share, join, configure,
troubleshoot, or manage Delta threads and worktrees.

> [!IMPORTANT]
> NEVER invoke the `delta` CLI directly via `run_command` — Antigravity's terminal sandbox
> blocks `delta` from accessing `~/Library/Application Support/delta` and the network.
> ALWAYS use the `delta_*` MCP tools exposed by this plugin.

## Command Routing

Interpret arguments after `/delta` as follows:

- **`/delta` (no arguments) or `/delta status`**:
  Call `delta_status` and `delta_auth_status`, then summarize the current binding, share URL,
  sync queue count, any errors/advice, and attached worktrees. Offer next actions.
  In Antigravity Desktop, `delta_status` also exposes the interactive **Delta** MCP App panel
  in the side pane (`aux_pane`, accessible via **Overview > Plugins** or `+`) and full-page
  sidebar (`global`).

- **`/delta share [email...]`**:
  1. Never share silently without confirming the audience unless emails were explicitly provided
     or the user already stated `team`/`organization`/`private`.
  2. If no audience was specified, call `delta_org_list` and ask the user with `ask_question`
     whether to share with their Delta team (`organization`), keep private sync (`private`),
     or invite specific email addresses.
  3. Call `delta_share` with the user's workspace `cwd` and chosen `visibility`/`emails`.
  4. Present the resulting `share_url` clearly and explain that teammates can join via
     `agy-delta join <share_url>` (CLI) or `delta_join_prepare` (Desktop 2.0).

- **`/delta unshare`**:
  Call `delta_unshare` and confirm that the thread is now private while keeping active syncing
  and explicit invitations intact.

- **`/delta join <link-or-thread-id>`**:
  1. Note that Antigravity cannot change an active session's workspace directory in place.
  2. Call `delta_join_prepare` with `link` to mount the shared checkouts on disk.
  3. Provide the exact mounted `directory` path and instruct the user to either:
     - **Antigravity CLI**: Run `agy-delta join <link>` in a terminal (auto-mounts, launches `agy` in the checkout, and cleans up mounts on exit), OR open `agy` in the mounted `directory`.
     - **Antigravity 2.0 Desktop**: Open the mounted `directory` as a workspace/project; `SessionStart` will automatically bind the conversation and inject thread history.

- **`/delta setup`**:
  1. Call `delta_org_list` so the user can choose a team (or skip for personal/private).
  2. Ask with `ask_question` for sync mode (`private`, `organization`, or `manual`).
  3. Call `delta_setup` with `cwd`, `mode`, and optional `organization_id` to write
     `.delta/settings.json` (automatically excluded via `.git/info/exclude`).

- **`/delta sync`**:
  Call `delta_sync_remote` to pull any unread teammate messages/comments and flush the outbox.

- **`/delta stop`**:
  Call `delta_stop_turn` to stop the currently running turn on the Delta thread.

- **`/delta org <list|current|switch|invite>`**:
  Route to `delta_org_list`, `delta_org_switch`, or `delta_org_invite`.

- **`/delta worktree <list|create|attach|detach|mount|diff|merge|separate|add>`**:
  - `list`: call `delta_worktree_list`
  - `create`: call `delta_worktree_create`
  - `attach` / `detach`: call `delta_worktree_attach` / `delta_worktree_detach`
  - `mount`: call `delta_worktree_mount`
  - `diff`: call `delta_worktree_diff` (always preview diff/conflicts before merging!)
  - `merge`: confirm with user if conflicts exist, then call `delta_worktree_merge` (or `delta_thread_merge` for subthreads)
  - `separate`: call `delta_worktree_separate`
  - `add`: call `delta_add_files`

- **Offline conflict (`reload_required`)**:
  Explain that offline edits conflicted with remote changes, and offer `delta_thread_fork`
  (to preserve local changes in a forked thread) or `delta_thread_discard` (`force=true` only after user confirmation).
