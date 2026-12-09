package agy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ErrNotFound indicates Antigravity's ConversationService has no persisted conversation for the requested ID (e.g. ephemeral /btw).
var ErrNotFound = errors.New("antigravity conversation not found")

// Conversation represents metadata returned by Antigravity's ConversationService/GetConversation.
type Conversation struct {
	ID       string `json:"id"`
	Metadata struct {
		ProjectID            string   `json:"projectId"`
		EnvironmentID        string   `json:"environmentId"`
		ParentConversationID string   `json:"parentConversationId"`
		RootConversationID   string   `json:"rootConversationId"`
		Tags                 []string `json:"tags"`
	} `json:"metadata"`
	Annotations struct {
		Title    string `json:"title"`
		Archived bool   `json:"archived"`
		Pinned   bool   `json:"pinned"`
		Starred  bool   `json:"starred"`
	} `json:"annotations"`
	State struct {
		Summary  string `json:"summary"`
		RunState string `json:"runState"`
	} `json:"state"`
}

// Client speaks Connect HTTP+JSON to Antigravity's local Language Server ConversationService.
type Client struct {
	Address    string
	CSRFToken  string
	HTTPClient *http.Client
}

// NewClient constructs a Client from an explicit LS address and CSRF token.
// Returns nil if either value is empty.
func NewClient(addr, csrfToken string) *Client {
	addr = strings.TrimSpace(addr)
	token := strings.TrimSpace(csrfToken)
	if addr == "" || token == "" {
		return nil
	}
	return &Client{
		Address:   addr,
		CSRFToken: token,
		HTTPClient: &http.Client{
			Timeout: 1500 * time.Millisecond,
		},
	}
}

// NewClientFromEnv constructs a Client using ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN.
// Returns nil if the environment variables are not present.
func NewClientFromEnv() *Client {
	return NewClient(os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
}

// GetConversation calls ConversationService/GetConversation for convID.
func (c *Client) GetConversation(ctx context.Context, convID string) (*Conversation, error) {
	if c == nil || c.Address == "" || convID == "" {
		return nil, fmt.Errorf("antigravity ConversationService unavailable")
	}
	base := c.Address
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	url := strings.TrimRight(base, "/") + "/product.v1.ConversationService/GetConversation"

	reqBody, err := json.Marshal(map[string]string{"conversationId": convID})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("x-antigravity-csrf-token", c.CSRFToken)

	hc := c.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 3 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(body))
		if resp.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, msg)
		}
		var errEnv struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(body, &errEnv) == nil && strings.EqualFold(strings.TrimSpace(errEnv.Code), "not_found") {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, msg)
		}
		return nil, fmt.Errorf("ConversationService/GetConversation HTTP %d: %s", resp.StatusCode, msg)
	}

	var conv Conversation
	if err := json.Unmarshal(body, &conv); err != nil {
		return nil, err
	}
	// Handle potential wrapped {"conversation": {...}} shape if returned by a newer LS version.
	if conv.ID == "" {
		var wrapped struct {
			Conversation Conversation `json:"conversation"`
		}
		if err := json.Unmarshal(body, &wrapped); err == nil && wrapped.Conversation.ID != "" {
			conv = wrapped.Conversation
		}
	}
	return &conv, nil
}

// DiscoverTranscriptPath locates an existing transcript JSONL file for convID across
// Antigravity Desktop and CLI brain directories.
func DiscoverTranscriptPath(convID string) string {
	id := strings.TrimSpace(convID)
	if id == "" || strings.ContainsAny(id, `/\`) || id == "." || id == ".." {
		return ""
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	candidates := []string{
		filepath.Join(home, ".gemini", "antigravity", "brain", id, ".system_generated", "logs", "transcript_full.jsonl"),
		filepath.Join(home, ".gemini", "antigravity", "brain", id, ".system_generated", "logs", "transcript.jsonl"),
		filepath.Join(home, ".gemini", "antigravity-cli", "brain", id, ".system_generated", "logs", "transcript_full.jsonl"),
		filepath.Join(home, ".gemini", "antigravity-cli", "brain", id, ".system_generated", "logs", "transcript.jsonl"),
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && !info.IsDir() {
			return p
		}
	}
	return ""
}

// ConversationDBStatus inspects the Antigravity app data directory derived from transcriptPath
// (`<appDataDir>/brain/<convID>/...`) and checks whether `<appDataDir>/conversations` exists
// and contains `<convID>.db`. Ephemeral conversations (such as `/btw`) have no persisted `.db` file.
func ConversationDBStatus(transcriptPath, convID string) (hasConvDir bool, dbExists bool) {
	id := strings.TrimSpace(convID)
	tp := strings.TrimSpace(transcriptPath)
	if id == "" || tp == "" || strings.ContainsAny(id, `/\`) || id == "." || id == ".." {
		return false, false
	}
	cur := filepath.Clean(tp)
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return false, false
		}
		if filepath.Base(cur) == id && filepath.Base(parent) == "brain" {
			appDataDir := filepath.Dir(parent)
			convDir := filepath.Join(appDataDir, "conversations")
			info, err := os.Stat(convDir)
			if err != nil || !info.IsDir() {
				return false, false
			}
			_, dbErr := os.Stat(filepath.Join(convDir, id+".db"))
			return true, dbErr == nil
		}
		cur = parent
	}
}
