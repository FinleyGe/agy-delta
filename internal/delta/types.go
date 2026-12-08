package delta

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	// SourceID is the stable producer source registered with Delta.
	SourceID = "antigravity"
	// ProducerName is the display name Delta renders for Antigravity activity.
	ProducerName = "Antigravity"

	// PluginContractMin is the minimum CLI contract version supported by this plugin.
	PluginContractMin = 8
	// PluginContractMax is the maximum CLI contract version supported by this plugin.
	PluginContractMax = 13
	// ChildContractVersion is the minimum contract supporting child subagent threads.
	ChildContractVersion = 7
)

// Contract represents `delta --json thread contract`.
type Contract struct {
	Operation string `json:"operation"`
	Min       int    `json:"min"`
	Max       int    `json:"max"`
}

// ValidateContract checks whether the installed Delta CLI contract range is compatible.
func ValidateContract(c Contract) error {
	if c.Operation != "contract" || c.Min < 0 || c.Max < c.Min {
		return fmt.Errorf("unexpected thread contract payload: %+v", c)
	}
	if c.Max < PluginContractMin {
		return fmt.Errorf("installed Delta CLI contract max (%d) is older than supported min (%d); please update Delta", c.Max, PluginContractMin)
	}
	if c.Min > PluginContractMax {
		return fmt.Errorf("installed Delta CLI contract min (%d) is newer than plugin max (%d); please update agy-delta", c.Min, PluginContractMax)
	}
	return nil
}

// NegotiateContract returns the highest mutually supported contract version.
func NegotiateContract(c Contract) (int, error) {
	if err := ValidateContract(c); err != nil {
		return 0, err
	}
	if c.Max < PluginContractMax {
		return c.Max, nil
	}
	return PluginContractMax, nil
}

// FailureClass classifies errors into transient (retry indefinitely) or permanent.
type FailureClass string

const (
	FailureTransient FailureClass = "transient"
	FailurePermanent FailureClass = "permanent"
)

// CommandError mirrors Delta CLI's typed JSON error envelope.
type CommandError struct {
	Code         string `json:"code"`
	Reason       string `json:"reason,omitempty"`
	Message      string `json:"message"`
	Retryable    *bool  `json:"retryable,omitempty"`
	RetryAfterMs *int64 `json:"retry_after_ms,omitempty"`
}

func (e *CommandError) Error() string {
	if e == nil {
		return ""
	}
	label := e.Code
	if e.Reason != "" && e.Reason != e.Code {
		label = fmt.Sprintf("%s (%s)", e.Code, e.Reason)
	}
	if label == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", label, e.Message)
}

// ClassifyFailure determines whether err should be retried indefinitely or requires user/repair action.
// Envelope `retryable` always wins; local fallback handles process_failed and timeout as transient.
func ClassifyFailure(err error) FailureClass {
	if err == nil {
		return FailurePermanent
	}
	var ce *CommandError
	if !errors.As(err, &ce) {
		return FailurePermanent
	}
	if ce.Retryable != nil {
		if *ce.Retryable {
			return FailureTransient
		}
		return FailurePermanent
	}
	switch ce.Code {
	case "process_failed", "timeout":
		return FailureTransient
	default:
		return FailurePermanent
	}
}

// PermanentFailureAdvice maps published Delta error codes to actionable user advice.
func PermanentFailureAdvice(code string, automatic bool, reason string) string {
	if reason == "organization_mismatch" {
		return "This thread already syncs to a different Delta team, so visibility cannot be changed."
	}
	switch code {
	case "not_visible", "authentication_required", "wrong_account":
		return "Check your Delta sign-in (`delta auth login`) and thread access permissions."
	case "organization_required":
		return "List teams with `/delta org list` and select one with `/delta org switch <ID>`."
	case "not_shared":
		if automatic {
			return "This repository has not finished setting up automatic Delta syncing."
		}
		return "Share the thread first using `/delta share`."
	case "invalid_reference":
		return "Verify the thread, worktree, path, or producer reference."
	case "invalid_record", "invalid_acknowledgment":
		return "This Delta CLI version could not record the message; update Delta or agy-delta."
	case "sequence_gap":
		return "Delta's record sequence is out of step with the local outbox; start a new conversation instead of resetting sequences."
	case "history_reset":
		return "Delta replaced this thread's history while local records were being sent."
	case "reload_required":
		return "Server rejected offline changes; run Fork & Restore (`delta_thread_fork`) or Discard (`delta_thread_discard`)."
	case "checkout_inactive":
		return "Re-mount the checkout before continuing."
	case "incompatible_app":
		return "Update or restart the Delta desktop app so CLI and app builds match."
	case "invalid_invocation":
		return "Plugin and Delta CLI contract versions mismatch; update Delta or agy-delta."
	default:
		return "Inspect the Delta error details and resolve the underlying cause."
	}
}

// ThreadAccess describes access state reported by `thread status`.
type ThreadAccess struct {
	State   string `json:"state"`
	IsOwner *bool  `json:"is_owner"`
}

// ThreadUpload describes background upload progress in `thread status`.
type ThreadUpload struct {
	State          string        `json:"state"`
	OrganizationID *string       `json:"organization_id"`
	Error          *CommandError `json:"error"`
}

// CheckoutInfo describes one mounted or attached checkout on disk.
type CheckoutInfo struct {
	Directory string `json:"directory"`
	State     string `json:"state"`
	Active    *bool  `json:"active,omitempty"`
}

// ThreadWorktreeItem describes a worktree attached to a thread.
type ThreadWorktreeItem struct {
	Reference string         `json:"reference"`
	Checkouts []CheckoutInfo `json:"checkouts"`
}

// ThreadWorktrees represents the worktrees object in `thread status`.
type ThreadWorktrees struct {
	Status string               `json:"status"`
	Items  []ThreadWorktreeItem `json:"items,omitempty"`
	Error  *CommandError        `json:"error,omitempty"`
}

// ThreadTurn reports the producer's active or superseded turn.
type ThreadTurn struct {
	Sequence int64  `json:"sequence"`
	Status   string `json:"status"`
}

// ProducerState reports sequence and turn state for `--source` + `--external-id`.
type ProducerState struct {
	Source       string      `json:"source"`
	ExternalID   string      `json:"external_id"`
	NextSequence int64       `json:"next_sequence"`
	Turn         *ThreadTurn `json:"turn"`
	ActorID      *string     `json:"actor_id,omitempty"`
}

// ThreadStatus is the JSON response of `delta --json thread status`.
type ThreadStatus struct {
	Operation  string          `json:"operation"`
	ThreadID   string          `json:"thread_id"`
	URL        *string         `json:"url"`
	Title      *string         `json:"title"`
	Access     ThreadAccess    `json:"access"`
	Visibility *string         `json:"visibility"`
	Upload     *ThreadUpload   `json:"upload"`
	Worktrees  ThreadWorktrees `json:"worktrees"`
	Producer   *ProducerState  `json:"producer"`
}

// ThreadCreateResult is the JSON response of `delta --json thread create`.
type ThreadCreateResult struct {
	ThreadID  string  `json:"thread_id"`
	Reference string  `json:"reference,omitempty"`
	URL       *string `json:"url,omitempty"`
}

// ThreadShareResult is the JSON response of `delta --json thread share`.
type ThreadShareResult struct {
	ThreadID   string  `json:"thread_id,omitempty"`
	URL        *string `json:"url,omitempty"`
	Visibility string  `json:"visibility,omitempty"`
}

// InviteRecipientResult is one recipient entry in `delta --json thread invite`.
type InviteRecipientResult struct {
	Email  string        `json:"email,omitempty"`
	Status string        `json:"status,omitempty"`
	Error  *CommandError `json:"error,omitempty"`
}

// ThreadInviteResult is the JSON response of `delta --json thread invite`.
type ThreadInviteResult struct {
	ThreadID string                  `json:"thread_id,omitempty"`
	URL      *string                 `json:"url,omitempty"`
	Results  []InviteRecipientResult `json:"results,omitempty"`
}

// AppendReceipt is one JSONL receipt emitted by `delta --json thread append`.
type AppendReceipt struct {
	Operation    string `json:"operation"`
	ThreadID     string `json:"thread_id"`
	Sequence     int64  `json:"sequence"`
	NextSequence int64  `json:"next_sequence"`
	Duplicate    bool   `json:"duplicate"`
	Version      string `json:"version"`
	Disposition  string `json:"disposition"` // "recorded" | "fenced" | "duplicate"
	TurnSequence *int64 `json:"turn_sequence"`
}

// ThreadMount describes a single mounted worktree inside MountedThread.
type ThreadMount struct {
	Reference string `json:"reference"`
	Name      string `json:"name"`
	Directory string `json:"directory"`
	State     string `json:"state"`
}

// MountedThread is the ready line emitted by `delta --json thread mount`.
type MountedThread struct {
	Operation string        `json:"operation"`
	ThreadID  string        `json:"thread_id"`
	Owner     string        `json:"owner"`
	Directory string        `json:"directory"`
	Worktrees []ThreadMount `json:"worktrees"`
}

// WorktreeCreateResult is returned by `delta --json worktree create`.
type WorktreeCreateResult struct {
	Reference string `json:"reference"`
}

// ThreadUser identifies an actor or collaborator on a thread.
type ThreadUser struct {
	UserID  *string `json:"user_id"`
	Name    *string `json:"name"`
	ActorID string  `json:"actor_id,omitempty"`
}

// WatchChild describes a subagent or subthread in `thread watch`.
type WatchChild struct {
	ThreadID  string `json:"thread_id"`
	Reference string `json:"reference"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Status    string `json:"status"`
}

// WatchItem represents one transcript item in `thread watch`.
type WatchItem struct {
	ID        string         `json:"id"`
	Kind      string         `json:"kind"`
	AfterID   *string        `json:"after_id"`
	TurnID    *string        `json:"turn_id"`
	Author    *ThreadUser    `json:"author"`
	CreatedAt *float64       `json:"created_at"`
	Open      bool           `json:"open"`
	Content   map[string]any `json:"content"`
}

// WatchCommentRegion describes a line range inside a file comment target.
type WatchCommentRegion struct {
	FirstLine int    `json:"first_line"`
	LastLine  int    `json:"last_line"`
	Status    string `json:"status"`
	Text      string `json:"text"`
}

// WatchCommentTarget describes what a comment points to ("transcript" or "file").
type WatchCommentTarget struct {
	Kind     string               `json:"kind"`
	ItemID   *string              `json:"item_id,omitempty"`
	Quote    string               `json:"quote,omitempty"`
	Worktree *string              `json:"worktree,omitempty"`
	Path     string               `json:"path,omitempty"`
	View     string               `json:"view,omitempty"`
	Regions  []WatchCommentRegion `json:"regions,omitempty"`
	Selected *string              `json:"selected,omitempty"`
}

// WatchComment represents a delivered comment in `thread watch`.
type WatchComment struct {
	ID            string              `json:"id"`
	Chain         string              `json:"chain"`
	AfterID       *string             `json:"after_id"`
	DeliveredWith string              `json:"delivered_with"`
	RoutedTo      *string             `json:"routed_to"`
	Author        ThreadUser          `json:"author"`
	CoAuthors     []ThreadUser        `json:"co_authors"`
	Agent         bool                `json:"agent"`
	CreatedAt     *float64            `json:"created_at"`
	Text          string              `json:"text"`
	Target        *WatchCommentTarget `json:"target"`
}

// WatchWorktree identifies a worktree attached to a watched thread.
type WatchWorktree struct {
	Reference string `json:"reference"`
	Name      string `json:"name"`
}

// WatchEvent is a decoded JSONL event from `delta --json thread watch`.
type WatchEvent struct {
	Type string `json:"type"`

	// ready
	ThreadID string         `json:"thread_id,omitempty"`
	Producer *ProducerState `json:"producer,omitempty"`

	// item / item.append / remove
	Item *WatchItem `json:"item,omitempty"`
	ID   string     `json:"id,omitempty"`
	Text string     `json:"text,omitempty"`

	// turn
	State  string      `json:"state,omitempty"`
	TurnID *string     `json:"turn_id,omitempty"`
	User   *ThreadUser `json:"user,omitempty"`

	// producer.turn
	Sequence int64  `json:"sequence,omitempty"`
	Status   string `json:"status,omitempty"`

	// presence
	Users []ThreadUser `json:"users,omitempty"`

	// children / child
	Children []WatchChild `json:"children,omitempty"`
	Child    *WatchChild  `json:"child,omitempty"`

	// worktrees
	Worktrees []WatchWorktree `json:"worktrees,omitempty"`

	// comment
	Comment *WatchComment `json:"comment,omitempty"`

	// error
	Error *CommandError `json:"error,omitempty"`
}

// ThreadForkResult is returned by `delta --json thread fork`.
type ThreadForkResult struct {
	ThreadID  string `json:"thread_id"`
	Reference string `json:"reference,omitempty"`
}

// ThreadListItem represents one entry returned by `delta --json thread list`.
type ThreadListItem struct {
	ID             string  `json:"id"`
	Name           string  `json:"name"`
	Archived       bool    `json:"archived"`
	JoinID         *string `json:"join_id"`
	Status         *string `json:"status"`
	CreatedAtUTC   string  `json:"created_at_utc"`
	Index          int     `json:"index"`
	GeneratedTitle string  `json:"generated_title"`
	Summary        string  `json:"summary"`
}

// ThreadTreeEntry represents one node in `delta --json thread tree`.
type ThreadTreeEntry struct {
	ID           string `json:"id"`
	ParentID     string `json:"parent_id"`
	Name         string `json:"name"`
	Kind         string `json:"kind"`
	Archived     bool   `json:"archived"`
	AgentSpawned bool   `json:"agent_spawned"`
	Current      bool   `json:"current"`
}

// ThreadTreeResult represents the response from `delta --json thread tree`.
type ThreadTreeResult struct {
	RootID     string            `json:"root_id"`
	RootName   string            `json:"root_name"`
	CurrentID  *string           `json:"current_id"`
	Threads    []ThreadTreeEntry `json:"threads"`
	NextCursor *int              `json:"next_cursor"`
}

// ThreadSearchOptions configures `delta --json thread search`.
type ThreadSearchOptions struct {
	Query     string
	Local     bool
	Subagents bool
	Limit     int
	SimilarTo string
}

// GenericResult holds arbitrary JSON returned by Delta CLI commands whose schema varies across versions.
type GenericResult map[string]any

// RawJSON helper for decoding unknown envelopes cleanly.
func extractEnvelopeError(raw []byte) *CommandError {
	var env struct {
		Error *CommandError `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err == nil && env.Error != nil && env.Error.Code != "" {
		return env.Error
	}
	return nil
}

// SanitizeCLIError wraps stdout/stderr error extraction when a CLI invocation fails.
func SanitizeCLIError(cmd string, stdout, stderr []byte, runErr error) error {
	lines := strings.Split(strings.TrimSpace(string(stdout)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if ce := extractEnvelopeError([]byte(line)); ce != nil {
			return ce
		}
	}
	if ce := extractEnvelopeError(stdout); ce != nil {
		return ce
	}
	msg := strings.TrimSpace(string(stderr))
	if msg == "" {
		msg = strings.TrimSpace(string(stdout))
	}
	if msg == "" && runErr != nil {
		msg = runErr.Error()
	}
	return &CommandError{
		Code:    "process_failed",
		Message: fmt.Sprintf("%s failed: %s", cmd, msg),
	}
}
