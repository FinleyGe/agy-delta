package agy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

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

// NewClientFromEnv constructs a Client using ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN.
// Returns (nil, nil) if the environment variables are not present.
func NewClientFromEnv() *Client {
	addr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	token := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	if addr == "" || token == "" {
		return nil
	}
	return &Client{
		Address:   addr,
		CSRFToken: token,
		HTTPClient: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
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
		return nil, fmt.Errorf("ConversationService/GetConversation HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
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
