package store

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/protocol"
	"github.com/finleyge/agy-delta/internal/remote"
)

// MountMode describes how the session's workspace checkout is managed.
type MountMode string

const (
	MountModeExisting MountMode = "existing"
	MountModeJoined   MountMode = "joined"
	MountModeShared   MountMode = "shared"
	MountModeIsolated MountMode = "isolated"
	MountModeExternal MountMode = "external"
)

// SessionBinding stores persistent Delta binding and sequence state for a conversation.
type SessionBinding struct {
	ConversationID       string        `json:"conversation_id"`
	ParentConversationID string        `json:"parent_conversation_id,omitempty"`
	Source               string        `json:"source"`
	ExternalID           string        `json:"external_id"`
	ThreadID             string        `json:"thread_id"`
	ThreadReference      string        `json:"thread_reference,omitempty"`
	ShareURL             string        `json:"share_url,omitempty"`
	Visibility           string        `json:"visibility,omitempty"`
	CheckoutDir          string        `json:"checkout_dir,omitempty"`
	CheckoutRef          string        `json:"checkout_ref,omitempty"`
	MountMode            MountMode     `json:"mount_mode,omitempty"`
	MountOwner           string        `json:"mount_owner,omitempty"`
	ExternalMount        bool          `json:"external_mount,omitempty"`
	ExternalManagedBy    string        `json:"external_managed_by,omitempty"`
	ExternalNodeID       string        `json:"external_node_id,omitempty"`
	AutoUpload           bool          `json:"auto_upload,omitempty"`
	OrganizationID       string        `json:"organization_id,omitempty"`
	NextSequence         int64         `json:"next_sequence"`
	ActiveTurnSeq        *int64        `json:"active_turn_seq,omitempty"`
	Superseded           bool          `json:"superseded,omitempty"`
	ReloadRequired       bool          `json:"reload_required,omitempty"`
	LastError            string        `json:"last_error,omitempty"`
	LastErrorAdvice      string        `json:"last_error_advice,omitempty"`
	LastTranscriptOffset int64         `json:"last_transcript_offset,omitempty"`
	LastStepIndex        int           `json:"last_step_index"`
	OwnerPID             int           `json:"owner_pid,omitempty"`
	TranscriptPath       string        `json:"transcript_path,omitempty"`
	LastActivityAt       time.Time     `json:"last_activity_at"`
	Ledger               remote.Ledger `json:"ledger"`
}

// PendingJoin stores a prepared join checkout waiting for an Antigravity session to open it.
type PendingJoin struct {
	ThreadID   string              `json:"thread_id"`
	ShareLink  string              `json:"share_link"`
	Owner      string              `json:"owner"`
	Directory  string              `json:"directory"`
	Worktrees  []delta.ThreadMount `json:"worktrees,omitempty"`
	MountPID   int                 `json:"mount_pid,omitempty"`
	CreatedAt  time.Time           `json:"created_at"`
	ConsumedBy string              `json:"consumed_by,omitempty"`
}

// Store persists session bindings, durable JSONL outboxes, and pending joins.
type Store struct {
	dataDir string
	mu      sync.Mutex
}

// ResolveDataDir resolves the plugin data directory in priority:
// AGY_DELTA_DATA_DIR -> PLUGIN_DATA -> ~/.gemini/antigravity-delta.
func ResolveDataDir() string {
	for _, envKey := range []string{"AGY_DELTA_DATA_DIR", "PLUGIN_DATA"} {
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			return v
		}
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), "agy-delta-data")
	}
	return filepath.Join(home, ".gemini", "antigravity-delta")
}

func standardDataDirs() []string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	return []string{
		filepath.Clean(filepath.Join(home, ".gemini", "antigravity", "plugin_data", "delta")),
		filepath.Clean(filepath.Join(home, ".gemini", "antigravity-cli", "plugin_data", "delta")),
		filepath.Clean(filepath.Join(home, ".gemini", "antigravity-delta")),
	}
}

// IsStandardDataDir reports whether dataDir is one of the standard Antigravity plugin data directories.
// Isolated/temp directories used in tests return false so they never scan user home state.
func IsStandardDataDir(dataDir string) bool {
	if strings.TrimSpace(dataDir) == "" {
		return false
	}
	clean := filepath.Clean(dataDir)
	for _, dir := range standardDataDirs() {
		if clean == dir {
			return true
		}
	}
	return false
}

// SiblingDataDirs returns other standard Antigravity plugin data directories on this machine
// only when dataDir itself matches one of the standard locations. Custom/temp directories
// return nil so isolated stores and unit tests never read user home state.
func SiblingDataDirs(dataDir string) []string {
	if !IsStandardDataDir(dataDir) {
		return nil
	}
	clean := filepath.Clean(dataDir)
	standard := standardDataDirs()
	out := make([]string, 0, len(standard)-1)
	for _, dir := range standard {
		if dir != clean {
			out = append(out, dir)
		}
	}
	return out
}

// SocketPath returns a macOS-safe short Unix domain socket path (< 104 bytes) for dataDir.
func SocketPath(dataDir string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(dataDir)))
	return filepath.Join("/tmp", "agy-delta-"+hex.EncodeToString(sum[:4])+".sock")
}

// New opens or initializes a Store at dataDir.
func New(dataDir string) (*Store, error) {
	if dataDir == "" {
		dataDir = ResolveDataDir()
	}
	for _, sub := range []string{"sessions", "outbox"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0700); err != nil {
			return nil, fmt.Errorf("create store dir: %w", err)
		}
	}
	return &Store{dataDir: dataDir}, nil
}

// DataDir returns the root directory used by this Store.
func (s *Store) DataDir() string {
	return s.dataDir
}

func safeID(id string) string {
	if id == "" {
		return "empty"
	}
	sum := sha256.Sum256([]byte(id))
	var b strings.Builder
	for _, r := range id {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	prefix := b.String()
	if len(prefix) > 32 {
		prefix = prefix[:32]
	}
	if prefix == "" {
		prefix = "conv"
	}
	return prefix + "-" + hex.EncodeToString(sum[:4])
}

func (s *Store) sessionPath(convID string) string {
	return filepath.Join(s.dataDir, "sessions", safeID(convID)+".json")
}

func (s *Store) outboxPath(convID string) string {
	return filepath.Join(s.dataDir, "outbox", safeID(convID)+".jsonl")
}

func (s *Store) pendingJoinsPath() string {
	return filepath.Join(s.dataDir, "pending_joins.json")
}

// GetSession loads a SessionBinding by conversationId, returning (nil, nil) if not found.
func (s *Store) GetSession(convID string) (*SessionBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getSessionLocked(convID)
}

func (s *Store) getSessionLocked(convID string) (*SessionBinding, error) {
	b, err := os.ReadFile(s.sessionPath(convID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var sb SessionBinding
	if err := json.Unmarshal(b, &sb); err != nil {
		return nil, fmt.Errorf("decode session %s: %w", convID, err)
	}
	if sb.NextSequence < 1 {
		sb.NextSequence = 1
	}
	if sb.Ledger.Items == nil {
		sb.Ledger.Items = make(map[string]string)
	}
	return &sb, nil
}

// SaveSession atomically persists a SessionBinding, preserving any higher on-disk NextSequence
// so a concurrent caller holding a stale SessionBinding snapshot cannot regress sequence numbers.
func (s *Store) SaveSession(sb *SessionBinding) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, err := s.getSessionLocked(sb.ConversationID); err == nil && existing != nil && existing.NextSequence > sb.NextSequence {
		sb.NextSequence = existing.NextSequence
	}
	return s.saveSessionLocked(sb)
}

func (s *Store) saveSessionLocked(sb *SessionBinding) error {
	if sb.NextSequence < 1 {
		sb.NextSequence = 1
	}
	if sb.Ledger.Items == nil {
		sb.Ledger.Items = make(map[string]string)
	}
	if sb.Ledger.Thread == "" {
		sb.Ledger.Thread = sb.ThreadID
	}
	data, err := json.MarshalIndent(sb, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(s.sessionPath(sb.ConversationID), data, 0600)
}

// ReadSessionsFromDir reads all persisted SessionBindings from <dataDir>/sessions
// without creating any directories. Missing directories return (nil, nil).
func ReadSessionsFromDir(dataDir string) ([]*SessionBinding, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, nil
	}
	sessionsDir := filepath.Join(dataDir, "sessions")
	entries, err := os.ReadDir(sessionsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []*SessionBinding
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(sessionsDir, e.Name()))
		if err != nil {
			continue
		}
		var sb SessionBinding
		if err := json.Unmarshal(b, &sb); err == nil && sb.ConversationID != "" {
			if sb.Ledger.Items == nil {
				sb.Ledger.Items = make(map[string]string)
			}
			out = append(out, &sb)
		}
	}
	return out, nil
}

// ListSessions returns all persisted SessionBindings.
func (s *Store) ListSessions() ([]*SessionBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ReadSessionsFromDir(s.dataDir)
}

// Enqueue assigns consecutive sequence numbers starting at NextSequence,
// appends them durably to the JSONL outbox BEFORE updating NextSequence in SessionBinding.
func (s *Store) Enqueue(convID string, updates []protocol.Update, turnSeq *int64) ([]protocol.Record, error) {
	if len(updates) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sb, err := s.getSessionLocked(convID)
	if err != nil {
		return nil, err
	}
	if sb == nil {
		return nil, fmt.Errorf("no Delta session bound for conversation %s", convID)
	}

	records := make([]protocol.Record, 0, len(updates))
	var appendBuf strings.Builder
	for _, upd := range updates {
		seq := sb.NextSequence
		rec := protocol.NewRecord(seq, turnSeq, upd)
		line, err := json.Marshal(rec)
		if err != nil {
			return nil, fmt.Errorf("marshal update seq %d: %w", seq, err)
		}
		appendBuf.Write(line)
		appendBuf.WriteByte('\n')
		records = append(records, rec)
		sb.NextSequence++
	}

	outboxFile := s.outboxPath(convID)
	f, err := os.OpenFile(outboxFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, fmt.Errorf("open outbox: %w", err)
	}
	if _, err := f.WriteString(appendBuf.String()); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("write outbox: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sync outbox: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, err
	}

	if err := s.saveSessionLocked(sb); err != nil {
		return nil, err
	}
	return records, nil
}

// Pending reads all unacknowledged records from the conversation's outbox in sequence order.
func (s *Store) Pending(convID string) ([]protocol.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingLocked(convID)
}

func (s *Store) pendingLocked(convID string) ([]protocol.Record, error) {
	f, err := os.Open(s.outboxPath(convID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	var recs []protocol.Record
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var raw struct {
			SchemaVersion int             `json:"schemaVersion"`
			Sequence      int64           `json:"sequence"`
			TurnSequence  *int64          `json:"turnSequence,omitempty"`
			Update        json.RawMessage `json:"update"`
		}
		if err := json.Unmarshal([]byte(line), &raw); err != nil {
			return nil, fmt.Errorf("decode outbox line: %w", err)
		}
		recs = append(recs, protocol.Record{
			SchemaVersion: raw.SchemaVersion,
			Sequence:      raw.Sequence,
			TurnSequence:  raw.TurnSequence,
			Update:        json.RawMessage(raw.Update),
		})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return recs, nil
}

// Acknowledge removes all records up to and including confirmed seqs from the outbox atomically.
func (s *Store) Acknowledge(convID string, seqs []int64) error {
	if len(seqs) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	ackSet := make(map[int64]struct{}, len(seqs))
	for _, seq := range seqs {
		ackSet[seq] = struct{}{}
	}
	pending, err := s.pendingLocked(convID)
	if err != nil {
		return err
	}
	var buf strings.Builder
	for _, rec := range pending {
		if _, ok := ackSet[rec.Sequence]; ok {
			continue
		}
		b, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return atomicWriteFile(s.outboxPath(convID), []byte(buf.String()), 0600)
}

// ValidateFrontier enforces Delta's sequence immutability invariant:
// Delta must never appear behind what was already acknowledged, nor ahead of NextSequence.
func ValidateFrontier(sb *SessionBinding, pending []protocol.Record, readyProducer *delta.ProducerState) error {
	if readyProducer == nil {
		return fmt.Errorf("Delta returned missing producer state for %s; existing binding preserved", sb.ConversationID)
	}
	if readyProducer.Source != sb.Source || readyProducer.ExternalID != sb.ExternalID {
		return fmt.Errorf("Delta returned mismatched producer %s/%s (expected %s/%s)", readyProducer.Source, readyProducer.ExternalID, sb.Source, sb.ExternalID)
	}
	ackedThrough := sb.NextSequence
	for _, rec := range pending {
		if rec.Sequence < ackedThrough {
			ackedThrough = rec.Sequence
		}
	}
	if readyProducer.NextSequence < ackedThrough {
		return fmt.Errorf("Delta lost acknowledged history (delta next_sequence=%d < acknowledged frontier=%d); start a new conversation rather than resetting sequences",
			readyProducer.NextSequence, ackedThrough)
	}
	if readyProducer.NextSequence > sb.NextSequence {
		return fmt.Errorf("Delta is ahead of local outbox (delta next_sequence=%d > local next_sequence=%d); do not reuse sequence numbers",
			readyProducer.NextSequence, sb.NextSequence)
	}
	return nil
}

// SavePendingJoin registers a mounted checkout directory waiting to be bound to a new session.
func (s *Store) SavePendingJoin(pj PendingJoin) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	joins, err := s.loadPendingJoinsLocked()
	if err != nil {
		return err
	}
	key := canonicalDir(pj.Directory)
	if pj.CreatedAt.IsZero() {
		pj.CreatedAt = time.Now().UTC()
	}
	joins[key] = pj
	data, err := json.MarshalIndent(joins, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(s.pendingJoinsPath(), data, 0600)
}

// MatchPendingJoin looks up a PendingJoin matching dir (exact or worktree subdir) and marks it consumed.
func (s *Store) MatchPendingJoin(dir string, convID string) (*PendingJoin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	joins, err := s.loadPendingJoinsLocked()
	if err != nil {
		return nil, err
	}
	target := canonicalDir(dir)
	for key, pj := range joins {
		if pj.ConsumedBy != "" && pj.ConsumedBy != convID {
			continue
		}
		matched := key == target
		if !matched {
			for _, wt := range pj.Worktrees {
				if canonicalDir(wt.Directory) == target {
					matched = true
					break
				}
			}
		}
		if matched {
			pj.ConsumedBy = convID
			joins[key] = pj
			if data, mErr := json.MarshalIndent(joins, "", "  "); mErr == nil {
				_ = atomicWriteFile(s.pendingJoinsPath(), data, 0600)
			}
			cp := pj
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *Store) loadPendingJoinsLocked() (map[string]PendingJoin, error) {
	b, err := os.ReadFile(s.pendingJoinsPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]PendingJoin), nil
		}
		return nil, err
	}
	var joins map[string]PendingJoin
	if err := json.Unmarshal(b, &joins); err != nil {
		return make(map[string]PendingJoin), nil
	}
	if joins == nil {
		joins = make(map[string]PendingJoin)
	}
	return joins, nil
}

func canonicalDir(dir string) string {
	if dir == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return filepath.Clean(dir)
}

func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
