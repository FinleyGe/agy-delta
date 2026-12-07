package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/finleyge/agy-delta/internal/daemon"
	"github.com/finleyge/agy-delta/internal/store"
)

const (
	// DefaultProtocolVersion is the MCP protocol version negotiated by default.
	DefaultProtocolVersion = "2025-03-26"
)

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Server implements an MCP Stdio server backed by the agy-delta daemon.
type Server struct {
	client  *daemon.IPCClient
	dataDir string
	selfBin string
	writeMu sync.Mutex
}

// NewServer constructs a stdio MCP Server targeting dataDir's daemon.
func NewServer(dataDir, selfBin string, client *daemon.IPCClient) *Server {
	if dataDir == "" {
		dataDir = store.ResolveDataDir()
	}
	if client == nil {
		client = daemon.NewIPCClient(dataDir)
	}
	return &Server{
		client:  client,
		dataDir: dataDir,
		selfBin: selfBin,
	}
}

// Serve runs the JSON-RPC 2.0 loop reading line-delimited JSON requests from r and writing to w.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	reader := bufio.NewReaderSize(r, 256*1024)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line, err := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			s.handleLine(ctx, []byte(trimmed), w)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (s *Server) handleLine(ctx context.Context, raw []byte, w io.Writer) {
	var req jsonRPCRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &jsonRPCError{Code: -32700, Message: fmt.Sprintf("parse error: %v", err)},
		})
		return
	}

	// Notifications have no ID and expect no response.
	if len(req.ID) == 0 || string(req.ID) == "null" && strings.HasPrefix(req.Method, "notifications/") {
		return
	}

	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &params)
		ver := DefaultProtocolVersion
		switch params.ProtocolVersion {
		case "2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25":
			ver = params.ProtocolVersion
		}
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": ver,
				"capabilities": map[string]any{
					"tools": map[string]any{
						"listChanged": false,
					},
					"resources": map[string]any{
						"listChanged": false,
					},
				},
				"serverInfo": map[string]any{
					"name":    "agy-delta",
					"version": "0.1.0",
				},
			},
		})

	case "ping":
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{},
		})

	case "tools/list":
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"tools": AllTools(),
			},
		})

	case "resources/list":
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"resources": []map[string]any{{
					"uri":         PanelResourceURI,
					"name":        "delta_panel",
					"description": "Interactive Delta collaboration and worktree panel for Antigravity Desktop.",
					"mimeType":    MCPAppMIMEType,
				}},
			},
		})

	case "resources/read":
		var params struct {
			URI string `json:"uri"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || params.URI == "" {
			s.send(w, jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &jsonRPCError{Code: -32602, Message: "invalid params: uri is required"},
			})
			return
		}
		if params.URI != PanelResourceURI {
			s.send(w, jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &jsonRPCError{Code: -32602, Message: fmt.Sprintf("unknown resource uri: %s", params.URI)},
			})
			return
		}
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"contents": []map[string]any{{
					"uri":      PanelResourceURI,
					"mimeType": MCPAppMIMEType,
					"text":     PanelHTML(),
					"_meta": map[string]any{
						"ui": map[string]any{
							"prefersBorder": false,
						},
					},
				}},
			},
		})

	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.send(w, jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &jsonRPCError{Code: -32602, Message: fmt.Sprintf("invalid params: %v", err)},
			})
			return
		}
		res, isErr := s.callTool(ctx, params.Name, params.Arguments)
		textBytes, _ := json.MarshalIndent(res, "", "  ")
		if isErr {
			if errMap, ok := res.(map[string]any); ok {
				if msg, ok := errMap["error"].(string); ok {
					textBytes = []byte(msg)
				}
			}
		}
		toolResult := map[string]any{
			"content": []map[string]any{{
				"type": "text",
				"text": string(textBytes),
			}},
			"isError": isErr,
		}
		if !isErr {
			if sc, ok := res.(map[string]any); ok {
				toolResult["structuredContent"] = sc
			}
		}
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  toolResult,
		})

	default:
		s.send(w, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &jsonRPCError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
		})
	}
}

func (s *Server) send(w io.Writer, resp jsonRPCResponse) {
	b, err := json.Marshal(resp)
	if err != nil {
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, _ = fmt.Fprintln(w, string(b))
}

func (s *Server) callTool(ctx context.Context, name string, args map[string]any) (any, bool) {
	if args == nil {
		args = map[string]any{}
	}
	// Inject ANTIGRAVITY_CONVERSATION_ID fallback unless delta_status explicitly requests all sessions.
	allStatus, _ := args["all"].(bool)
	if !(name == "delta_status" && allStatus) {
		if _, ok := args["conversation_id"]; !ok || args["conversation_id"] == "" {
			if envConv := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); envConv != "" {
				args["conversation_id"] = envConv
			}
		}
	}

	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Ensure daemon is running when talking via Unix socket (skip when testing with mock HTTP transport).
	if s.client.SocketPath != "" {
		if err := s.client.EnsureDaemon(tctx, s.selfBin); err != nil {
			return map[string]any{"error": err.Error()}, true
		}
	}

	routeMap := map[string]string{
		"delta_status":            "/api/status",
		"delta_auth_status":       "/api/auth/status",
		"delta_org_list":          "/api/org/list",
		"delta_org_switch":        "/api/org/switch",
		"delta_org_invite":        "/api/org/invite",
		"delta_share":             "/api/share",
		"delta_unshare":           "/api/unshare",
		"delta_invite":            "/api/invite",
		"delta_join_prepare":      "/api/join/prepare",
		"delta_setup":             "/api/setup",
		"delta_sync_remote":       "/api/sync",
		"delta_stop_turn":         "/api/stop",
		"delta_read_history":      "/api/history",
		"delta_worktree_list":     "/api/worktree/list",
		"delta_worktree_create":   "/api/worktree/create",
		"delta_worktree_attach":   "/api/worktree/attach",
		"delta_worktree_detach":   "/api/worktree/detach",
		"delta_worktree_mount":    "/api/worktree/mount",
		"delta_worktree_diff":     "/api/worktree/diff",
		"delta_worktree_merge":    "/api/worktree/merge",
		"delta_worktree_separate": "/api/worktree/separate",
		"delta_thread_merge":      "/api/thread/merge",
		"delta_add_files":         "/api/worktree/add",
		"delta_thread_fork":       "/api/thread/fork",
		"delta_thread_discard":    "/api/thread/discard",
	}

	route, ok := routeMap[name]
	if !ok {
		return map[string]any{"error": fmt.Sprintf("unknown tool %q", name)}, true
	}

	var out any
	if err := s.client.PostJSON(tctx, route, args, &out); err != nil {
		return map[string]any{"error": err.Error()}, true
	}
	return out, false
}
