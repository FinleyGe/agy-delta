package policy

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPolicySaveLoadAndGitExclude(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command("git", "init", dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, string(out))
	}

	root, err := GitRoot(dir)
	if err != nil {
		t.Fatalf("GitRoot: %v", err)
	}
	if root == "" {
		t.Fatalf("empty GitRoot")
	}

	if s, err := Load(root); err != nil || s != nil {
		t.Fatalf("expected (nil, nil) before save, got (%+v, %v)", s, err)
	}

	if err := Save(root, Settings{
		Threads: ThreadsPolicy{Mode: ModePrivate, Organization: "org_123"},
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	loaded, err := Load(root)
	if err != nil || loaded == nil || loaded.Threads.Mode != ModePrivate || loaded.Threads.Organization != "org_123" {
		t.Fatalf("Load = (%+v, %v)", loaded, err)
	}

	excludeBytes, err := os.ReadFile(filepath.Join(root, ".git", "info", "exclude"))
	if err != nil {
		t.Fatalf("read .git/info/exclude: %v", err)
	}
	if !strings.Contains(string(excludeBytes), ".delta/settings.json") {
		t.Fatalf("expected .delta/settings.json in .git/info/exclude, got:\n%s", string(excludeBytes))
	}
}
