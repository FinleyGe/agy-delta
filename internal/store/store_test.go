package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/finleyge/agy-delta/internal/delta"
	"github.com/finleyge/agy-delta/internal/protocol"
)

func TestStoreSessionOutboxAndPendingJoin(t *testing.T) {
	st, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("New store: %v", err)
	}

	sb := &SessionBinding{
		ConversationID: "conv-abc-123",
		Source:         delta.SourceID,
		ExternalID:     "conv-abc-123",
		ThreadID:       "thread_1",
		NextSequence:   1,
	}
	if err := st.SaveSession(sb); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	loaded, err := st.GetSession("conv-abc-123")
	if err != nil || loaded == nil || loaded.ThreadID != "thread_1" {
		t.Fatalf("GetSession = (%+v, %v)", loaded, err)
	}

	turn := int64(1)
	recs, err := st.Enqueue("conv-abc-123", []protocol.Update{
		protocol.NewStateUpdate("running"),
		protocol.NewUserMessage("m1", "hi", ""),
	}, &turn)
	if err != nil || len(recs) != 2 {
		t.Fatalf("Enqueue = (%+v, %v)", recs, err)
	}
	if recs[0].Sequence != 1 || recs[1].Sequence != 2 {
		t.Fatalf("unexpected sequences: %+v", recs)
	}

	pending, err := st.Pending("conv-abc-123")
	if err != nil || len(pending) != 2 {
		t.Fatalf("Pending = (%d, %v)", len(pending), err)
	}

	// ValidateFrontier checks
	if err := ValidateFrontier(loaded, pending, &delta.ProducerState{
		Source: delta.SourceID, ExternalID: "conv-abc-123", NextSequence: 1,
	}); err != nil {
		t.Fatalf("expected valid frontier before reload, got: %v", err)
	}
	loadedAfter, _ := st.GetSession("conv-abc-123")
	if loadedAfter.NextSequence != 3 {
		t.Fatalf("expected NextSequence=3, got %d", loadedAfter.NextSequence)
	}
	if err := ValidateFrontier(loadedAfter, pending, &delta.ProducerState{
		Source: delta.SourceID, ExternalID: "conv-abc-123", NextSequence: 1,
	}); err != nil {
		t.Fatalf("expected valid frontier at ackedThrough=1, got: %v", err)
	}
	if err := ValidateFrontier(loadedAfter, pending, &delta.ProducerState{
		Source: delta.SourceID, ExternalID: "conv-abc-123", NextSequence: 4,
	}); err == nil {
		t.Fatalf("expected error when Delta is ahead of local outbox")
	}

	if err := st.Acknowledge("conv-abc-123", []int64{1}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}
	pending, _ = st.Pending("conv-abc-123")
	if len(pending) != 1 || pending[0].Sequence != 2 {
		t.Fatalf("expected only seq 2 pending, got %+v", pending)
	}

	// SaveSession with a stale lower NextSequence must preserve the higher on-disk NextSequence (3).
	stale := *loaded
	stale.NextSequence = 1
	if err := st.SaveSession(&stale); err != nil {
		t.Fatalf("SaveSession stale: %v", err)
	}
	if stale.NextSequence != 3 {
		t.Fatalf("expected stale.NextSequence updated to 3, got %d", stale.NextSequence)
	}
	reloaded, err := st.GetSession("conv-abc-123")
	if err != nil || reloaded == nil || reloaded.NextSequence != 3 {
		t.Fatalf("expected NextSequence=3 preserved on disk, got %+v err=%v", reloaded, err)
	}

	// PendingJoin matching
	joinDir := filepath.Join(t.TempDir(), "mounted")
	_ = os.MkdirAll(joinDir, 0755)
	if err := st.SavePendingJoin(PendingJoin{
		ThreadID:  "thread_join_1",
		ShareLink: "https://delta.dev/join/thread_join_1",
		Owner:     "owner-1",
		Directory: joinDir,
	}); err != nil {
		t.Fatalf("SavePendingJoin: %v", err)
	}
	matched, err := st.MatchPendingJoin(joinDir, "conv-new")
	if err != nil || matched == nil || matched.ThreadID != "thread_join_1" {
		t.Fatalf("MatchPendingJoin = (%+v, %v)", matched, err)
	}
	// Second conversation must not consume the same PendingJoin
	matched2, _ := st.MatchPendingJoin(joinDir, "conv-other")
	if matched2 != nil {
		t.Fatalf("expected already-consumed PendingJoin to return nil for other conversation")
	}
}

func TestResolveDataDirPrecedence(t *testing.T) {
	t.Setenv("PLUGIN_DATA", "/tmp/from-plugin-data")
	t.Setenv("AGY_DELTA_DATA_DIR", "/tmp/from-explicit-env")
	if got := ResolveDataDir(); got != "/tmp/from-explicit-env" {
		t.Fatalf("expected AGY_DELTA_DATA_DIR to take precedence over PLUGIN_DATA, got %q", got)
	}

	t.Setenv("AGY_DELTA_DATA_DIR", "")
	if got := ResolveDataDir(); got != "/tmp/from-plugin-data" {
		t.Fatalf("expected fallback to PLUGIN_DATA, got %q", got)
	}
}

func TestReadSessionsFromDirAndSiblingDataDirs(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	got, err := ReadSessionsFromDir(missingDir)
	if err != nil || len(got) != 0 {
		t.Fatalf("expected (nil, nil) for missing dir, got (%+v, %v)", got, err)
	}
	if _, statErr := os.Stat(missingDir); !os.IsNotExist(statErr) {
		t.Fatalf("ReadSessionsFromDir must not create missing dir, statErr=%v", statErr)
	}

	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)

	if siblings := SiblingDataDirs(t.TempDir()); len(siblings) != 0 {
		t.Fatalf("expected no sibling dirs for custom temp dir, got %+v", siblings)
	}

	desktopDir := filepath.Join(fakeHome, ".gemini", "antigravity", "plugin_data", "delta")
	cliDir := filepath.Join(fakeHome, ".gemini", "antigravity-cli", "plugin_data", "delta")
	fallbackDir := filepath.Join(fakeHome, ".gemini", "antigravity-delta")
	siblings := SiblingDataDirs(desktopDir)
	if len(siblings) != 2 || siblings[0] != cliDir || siblings[1] != fallbackDir {
		t.Fatalf("unexpected sibling dirs for desktop: %+v", siblings)
	}

	cliStore, err := New(cliDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := cliStore.SaveSession(&SessionBinding{
		ConversationID: "conv-from-cli",
		ThreadID:       "thread-cli-1",
	}); err != nil {
		t.Fatal(err)
	}
	readBack, err := ReadSessionsFromDir(cliDir)
	if err != nil || len(readBack) != 1 || readBack[0].ConversationID != "conv-from-cli" {
		t.Fatalf("ReadSessionsFromDir unexpected: (%+v, %v)", readBack, err)
	}
}
