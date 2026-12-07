package mcp

import (
	_ "embed"
	"os"
	"strings"
)

const (
	// PanelResourceURI is the MCP Apps ui:// resource URI for the Delta collaboration panel.
	PanelResourceURI = "ui://delta/panel.html"
	// MCPAppMIMEType is the required MIME type for MCP Apps HTML views.
	MCPAppMIMEType = "text/html;profile=mcp-app"
)

//go:embed ui/panel.html
var embeddedPanelHTML string

// PanelHTML returns the MCP App HTML document, allowing live override via AGY_DELTA_PANEL_HTML.
func PanelHTML() string {
	if override := strings.TrimSpace(os.Getenv("AGY_DELTA_PANEL_HTML")); override != "" {
		if b, err := os.ReadFile(override); err == nil && len(b) > 0 {
			return string(b)
		}
	}
	return embeddedPanelHTML
}
