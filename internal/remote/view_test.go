package remote

import (
	"strings"
	"testing"

	"github.com/finleyge/agy-delta/internal/delta"
)

func strPtr(s string) *string { return &s }

func TestRemoteViewOrderingAppendEditRemoveAndReconnect(t *testing.T) {
	ledger := Ledger{Thread: "t1", Items: make(map[string]string)}
	v := NewRemoteView("t1", ledger, 10_000)

	// Arrival order: it_2 depends on it_1 (arrives out of order)
	v.ApplyEvent(delta.WatchEvent{Type: "ready", ThreadID: "t1"})
	v.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_2",
			Kind:    "agent_message",
			AfterID: strPtr("it_1"),
			Author:  &delta.ThreadUser{Name: strPtr("Bob")},
			Open:    true,
			Content: map[string]any{"text": "Hello "},
		},
	})
	v.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_1",
			Kind:    "user_message",
			Author:  &delta.ThreadUser{Name: strPtr("Ada")},
			Open:    false,
			Content: map[string]any{"text": "Please check"},
		},
	})
	// agent_thought must be excluded from model context
	v.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_thought",
			Kind:    "agent_thought",
			Author:  &delta.ThreadUser{Name: strPtr("Bob")},
			Open:    false,
			Content: map[string]any{"text": "Secret internal thought"},
		},
	})

	// Before live, DrainPending returns nothing
	if rows := v.DrainPending(); len(rows) != 0 {
		t.Fatalf("expected 0 rows before live, got %d", len(rows))
	}

	v.ApplyEvent(delta.WatchEvent{Type: "live"})
	rows := v.DrainPending()
	// it_2 is still open, it_thought is omitted from model context -> only it_1
	if len(rows) != 1 || rows[0].ID != "it_1" {
		t.Fatalf("expected only it_1 after live, got %+v", rows)
	}

	// Complete it_2 via item.append + item(open:false)
	if err := v.ApplyEvent(delta.WatchEvent{Type: "item.append", ID: "it_2", Text: "world!"}); err != nil {
		t.Fatalf("AppendItemText: %v", err)
	}
	v.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_2",
			Kind:    "agent_message",
			AfterID: strPtr("it_1"),
			Author:  &delta.ThreadUser{Name: strPtr("Bob")},
			Open:    false,
			Content: map[string]any{"text": "Hello world!"},
		},
	})
	rows = v.DrainPending()
	if len(rows) != 1 || rows[0].ID != "it_2" || !strings.Contains(rows[0].Text, "Hello world!") {
		t.Fatalf("expected completed it_2, got %+v", rows)
	}

	// Edit it_1 -> correction row
	v.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_1",
			Kind:    "user_message",
			Author:  &delta.ThreadUser{Name: strPtr("Ada")},
			Open:    false,
			Content: map[string]any{"text": "Please check carefully"},
		},
	})
	rows = v.DrainPending()
	if len(rows) != 1 || !strings.Contains(rows[0].Text, "changed an earlier") {
		t.Fatalf("expected edit correction row, got %+v", rows)
	}

	// Reconnect with same ledger -> must not duplicate, and missing it_2 emits removal notice
	v2 := NewRemoteView("t1", v.Ledger, 10_000)
	v2.ApplyEvent(delta.WatchEvent{Type: "ready", ThreadID: "t1"})
	v2.ApplyEvent(delta.WatchEvent{
		Type: "item",
		Item: &delta.WatchItem{
			ID:      "it_1",
			Kind:    "user_message",
			Author:  &delta.ThreadUser{Name: strPtr("Ada")},
			Open:    false,
			Content: map[string]any{"text": "Please check carefully"},
		},
	})
	v2.ApplyEvent(delta.WatchEvent{Type: "live"})
	rows = v2.DrainPending()
	if len(rows) != 1 || !strings.Contains(rows[0].Text, "was removed from the shared thread") {
		t.Fatalf("expected only removal notice for it_2 on reconnect, got %+v", rows)
	}
}

func TestRemoteViewCommentsAndBudget(t *testing.T) {
	v := NewRemoteView("t2", Ledger{Thread: "t2"}, 250)
	v.ApplyEvent(delta.WatchEvent{Type: "ready", ThreadID: "t2"})
	for i := 1; i <= 5; i++ {
		id := string(rune('a' + i - 1))
		v.ApplyEvent(delta.WatchEvent{
			Type: "item",
			Item: &delta.WatchItem{
				ID:      "msg-" + id,
				Kind:    "user_message",
				Author:  &delta.ThreadUser{Name: strPtr("Ada")},
				Open:    false,
				Content: map[string]any{"text": strings.Repeat(id, 120)},
			},
		})
	}
	v.ApplyEvent(delta.WatchEvent{Type: "live"})
	rows := v.DrainPending()
	if len(rows) < 2 || rows[0].ID != "delta:omitted" {
		t.Fatalf("expected omitted placeholder row first under tight budget, got %+v", rows)
	}

	// Now test file comment + reply chain rendering
	sel := "return nil"
	v.ApplyEvent(delta.WatchEvent{
		Type: "comment",
		Comment: &delta.WatchComment{
			ID:     "c1",
			Chain:  "c1",
			Author: delta.ThreadUser{Name: strPtr("Ada")},
			Text:   "Handle error here",
			Target: &delta.WatchCommentTarget{
				Kind:     "file",
				Path:     "main.go",
				Selected: &sel,
				Regions: []delta.WatchCommentRegion{
					{FirstLine: 10, LastLine: 10, Status: "added", Text: "return nil"},
				},
			},
		},
	})
	v.ApplyEvent(delta.WatchEvent{
		Type: "comment",
		Comment: &delta.WatchComment{
			ID:      "c2",
			Chain:   "c1",
			AfterID: strPtr("c1"),
			Author:  delta.ThreadUser{Name: strPtr("Bob")},
			Text:    "Agreed, let's return err",
		},
	})
	rows = v.DrainPending()
	if len(rows) != 2 {
		t.Fatalf("expected 2 comment rows, got %d", len(rows))
	}
	if !strings.Contains(rows[1].Text, "<file>main.go</file>") || !strings.Contains(rows[1].Text, "Handle error here") || !strings.Contains(rows[1].Text, "Agreed, let&#39;s return err") {
		t.Fatalf("unexpected reply comment rendering:\n%s", rows[1].Text)
	}
}

func TestRenderItemToolCallDeduplicatesRawOutput(t *testing.T) {
	// 1. Both text content and rawOutput -> render content text once and omit rawOutput.
	itemWithTextAndRaw := delta.WatchItem{
		ID:   "tc_1",
		Kind: "tool_call",
		Content: map[string]any{
			"title":  "Read config.json",
			"status": "completed",
			"content": []any{
				map[string]any{
					"type": "content",
					"content": map[string]any{
						"type": "text",
						"text": "line 1\nline 2",
					},
				},
			},
			"rawOutput": "line 1\nline 2",
		},
	}
	out1 := RenderItem(itemWithTextAndRaw, "t1", false)
	if !strings.Contains(out1, "line 1\nline 2") {
		t.Fatalf("expected text content in output, got:\n%s", out1)
	}
	if strings.Contains(out1, "Output:") {
		t.Fatalf("expected rawOutput to be omitted when text content is present, got:\n%s", out1)
	}

	// 2. Diff content and rawOutput -> render diff and omit rawOutput.
	itemWithDiffAndRaw := delta.WatchItem{
		ID:   "tc_2",
		Kind: "tool_call",
		Content: map[string]any{
			"title":  "Edit main.go",
			"status": "completed",
			"content": []any{
				map[string]any{
					"type":  "diff",
					"path":  "main.go",
					"patch": "@@ -1 +1 @@\n-old\n+new",
				},
			},
			"rawOutput": map[string]any{"ok": true},
		},
	}
	out2 := RenderItem(itemWithDiffAndRaw, "t1", false)
	if !strings.Contains(out2, "Changed main.go:") || !strings.Contains(out2, "+new") {
		t.Fatalf("expected diff content in output, got:\n%s", out2)
	}
	if strings.Contains(out2, "Output:") {
		t.Fatalf("expected rawOutput to be omitted when diff content is present, got:\n%s", out2)
	}

	// 3. Only terminal content + string rawOutput -> render Terminal and plain-text Output without JSON-escaping.
	itemWithTerminalAndRaw := delta.WatchItem{
		ID:   "tc_3",
		Kind: "tool_call",
		Content: map[string]any{
			"title":  "Run tests",
			"status": "completed",
			"content": []any{
				map[string]any{
					"type":       "terminal",
					"terminalId": "term-123",
				},
			},
			"rawOutput": "PASS\n\"quoted\"\n",
		},
	}
	out3 := RenderItem(itemWithTerminalAndRaw, "t1", false)
	if !strings.Contains(out3, "Terminal term-123") {
		t.Fatalf("expected terminal line in output, got:\n%s", out3)
	}
	if !strings.Contains(out3, "Output:\nPASS\n\"quoted\"") {
		t.Fatalf("expected plain-text rawOutput without JSON escaping, got:\n%s", out3)
	}

	// 4. No content + structured map rawOutput -> render Output with JSON object.
	itemWithMapRaw := delta.WatchItem{
		ID:   "tc_4",
		Kind: "tool_call",
		Content: map[string]any{
			"title":     "Check status",
			"status":    "completed",
			"rawOutput": map[string]any{"healthy": true},
		},
	}
	out4 := RenderItem(itemWithMapRaw, "t1", false)
	if !strings.Contains(out4, "Output:\n{\"healthy\":true}") {
		t.Fatalf("expected JSON-marshaled map rawOutput, got:\n%s", out4)
	}
}
