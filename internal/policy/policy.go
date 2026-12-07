package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Mode defines automatic syncing behavior for a Git repository.
type Mode string

const (
	ModeManual       Mode = "manual"
	ModePrivate      Mode = "private"
	ModeOrganization Mode = "organization"
)

// ThreadsPolicy maps `.delta/settings.json`'s `threads` object.
type ThreadsPolicy struct {
	Mode         Mode   `json:"mode"`
	Organization string `json:"organization,omitempty"`
}

// Settings mirrors `<repo>/.delta/settings.json`.
type Settings struct {
	Threads ThreadsPolicy `json:"threads"`
}

// GitRoot returns the top-level Git checkout directory for dir, or error if dir is not inside a Git repo.
func GitRoot(dir string) (string, error) {
	if dir == "" {
		return "", fmt.Errorf("empty directory")
	}
	cmd := exec.Command("git", "-C", dir, "rev-parse", "--show-toplevel")
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("not a git repository (%s): %s", dir, strings.TrimSpace(errBuf.String()))
	}
	root := strings.TrimSpace(out.String())
	if root == "" {
		return "", fmt.Errorf("empty git root for %s", dir)
	}
	return filepath.Clean(root), nil
}

// Load reads and validates `<gitRoot>/.delta/settings.json`.
// Returns (nil, nil) if the file does not exist.
func Load(gitRoot string) (*Settings, error) {
	p := filepath.Join(gitRoot, ".delta", "settings.json")
	b, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var s Settings
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("invalid .delta/settings.json: %w", err)
	}
	switch s.Threads.Mode {
	case ModeManual, ModePrivate, ModeOrganization:
	default:
		return nil, fmt.Errorf("invalid threads.mode %q in .delta/settings.json (expected manual, private, or organization)", s.Threads.Mode)
	}
	return &s, nil
}

// Save writes `<gitRoot>/.delta/settings.json` and ensures `.delta/settings.json` is excluded via `.git/info/exclude`.
func Save(gitRoot string, s Settings) error {
	switch s.Threads.Mode {
	case ModeManual, ModePrivate, ModeOrganization:
	default:
		return fmt.Errorf("invalid threads.mode %q (expected manual, private, or organization)", s.Threads.Mode)
	}
	deltaDir := filepath.Join(gitRoot, ".delta")
	if err := os.MkdirAll(deltaDir, 0755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.WriteFile(filepath.Join(deltaDir, "settings.json"), data, 0644); err != nil {
		return err
	}
	return ensureGitExclude(gitRoot, ".delta/settings.json")
}

func ensureGitExclude(gitRoot, pattern string) error {
	cmd := exec.Command("git", "-C", gitRoot, "rev-parse", "--git-path", "info/exclude")
	out, err := cmd.Output()
	if err != nil {
		return nil // Best-effort if git dir is unusual
	}
	excludePath := strings.TrimSpace(string(out))
	if !filepath.IsAbs(excludePath) {
		excludePath = filepath.Join(gitRoot, excludePath)
	}
	if err := os.MkdirAll(filepath.Dir(excludePath), 0755); err != nil {
		return err
	}
	existing, _ := os.ReadFile(excludePath)
	for _, line := range strings.Split(string(existing), "\n") {
		if strings.TrimSpace(line) == pattern {
			return nil
		}
	}
	f, err := os.OpenFile(excludePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if len(existing) > 0 && existing[len(existing)-1] != '\n' {
		_, _ = f.WriteString("\n")
	}
	_, err = f.WriteString(pattern + "\n")
	return err
}
