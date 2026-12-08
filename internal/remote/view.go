package remote

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"sort"
	"strings"

	"github.com/finleyge/agy-delta/internal/delta"
)

const (
	// OmittedMarker records snapshot items omitted from agent context due to the 400k char budget.
	OmittedMarker = "omitted"
	// DefaultSnapshotBudget is ~100k tokens (400,000 chars) matching Delta's Claude Code plugin.
	DefaultSnapshotBudget = 400_000
	// SectionLimit caps large tool outputs / patches inside a rendered item.
	SectionLimit = 8_000
	// RowLimit caps a single rendered item injected into the model context.
	RowLimit = 24_000
	// DisplayLimit caps human-facing summary lines.
	DisplayLimit = 2_000
	// SnapshotTailCount is how many newest items are drawn for human display on initial join.
	SnapshotTailCount = 5
)

// Ledger remembers which remote items/comments have already been injected into the agent's context.
type Ledger struct {
	Thread string            `json:"thread"`
	Items  map[string]string `json:"items"`
}

// RenderedRow is an ordered context update ready to be injected into Antigravity.
type RenderedRow struct {
	ID           string
	Text         string
	UserMarkdown string
	Fingerprint  string
	Quiet        bool
	Omits        []string
}

type unsettledChange struct {
	removed bool
	last    any
	quiet   bool
}

// RemoteView maintains an ordered, deduplicated projection of a watched Delta thread.
type RemoteView struct {
	Thread       string
	Ledger       Ledger
	Budget       int
	SnapshotDone bool

	items        map[string]delta.WatchItem
	itemOrder    []string
	comments     map[string]delta.WatchComment
	commentOrder []string
	unsettled    map[string]unsettledChange
	unsettledSeq []string
	removed      map[string]struct{}

	omitted       map[string]struct{}
	omitting      []string
	tail          map[string]struct{}
	hidden        int
	hiddenOmitted int

	// Latest state snapshots for UI/status consumers.
	Presence  []delta.ThreadUser
	Turn      *delta.WatchEvent
	Children  map[string]delta.WatchChild
	Worktrees []delta.WatchWorktree
}

// NewRemoteView constructs a RemoteView backed by an existing or empty Ledger.
func NewRemoteView(thread string, ledger Ledger, budget int) *RemoteView {
	if ledger.Items == nil {
		ledger.Items = make(map[string]string)
	}
	if ledger.Thread == "" {
		ledger.Thread = thread
	}
	if budget <= 0 {
		budget = DefaultSnapshotBudget
	}
	return &RemoteView{
		Thread:    thread,
		Ledger:    ledger,
		Budget:    budget,
		items:     make(map[string]delta.WatchItem),
		comments:  make(map[string]delta.WatchComment),
		unsettled: make(map[string]unsettledChange),
		removed:   make(map[string]struct{}),
		omitted:   make(map[string]struct{}),
		tail:      make(map[string]struct{}),
		Children:  make(map[string]delta.WatchChild),
	}
}

// Reset starts a fresh watch connection snapshot while preserving Ledger across reconnects.
func (v *RemoteView) Reset() {
	v.items = make(map[string]delta.WatchItem)
	v.itemOrder = nil
	v.comments = make(map[string]delta.WatchComment)
	v.commentOrder = nil
	v.unsettled = make(map[string]unsettledChange)
	v.unsettledSeq = nil
	v.SnapshotDone = false
	v.omitted = make(map[string]struct{})
	v.omitting = nil
	v.tail = make(map[string]struct{})
	v.hidden = 0
	v.hiddenOmitted = 0
}

// ApplyEvent updates the view from one WatchEvent emitted by `delta thread watch`.
func (v *RemoteView) ApplyEvent(ev delta.WatchEvent) error {
	switch ev.Type {
	case "ready":
		v.Reset()
	case "item":
		if ev.Item != nil {
			v.UpsertItem(*ev.Item)
		}
	case "item.append":
		return v.AppendItemText(ev.ID, ev.Text)
	case "remove":
		v.RemoveItem(ev.ID)
	case "comment":
		if ev.Comment != nil {
			v.UpsertComment(*ev.Comment)
		}
	case "comment.remove":
		v.RemoveComment(ev.ID)
	case "live":
		v.EndSnapshot()
	case "presence":
		v.Presence = append([]delta.ThreadUser(nil), ev.Users...)
	case "turn":
		cp := ev
		v.Turn = &cp
	case "children":
		v.Children = make(map[string]delta.WatchChild, len(ev.Children))
		for _, ch := range ev.Children {
			v.Children[ch.ThreadID] = ch
		}
	case "child":
		if ev.Child != nil {
			v.Children[ev.Child.ThreadID] = *ev.Child
		}
	case "child.remove":
		delete(v.Children, ev.ThreadID)
	case "worktrees":
		v.Worktrees = append([]delta.WatchWorktree(nil), ev.Worktrees...)
	}
	return nil
}

// UpsertItem inserts or updates an item.
func (v *RemoteView) UpsertItem(item delta.WatchItem) {
	delete(v.removed, item.ID)
	if _, exists := v.items[item.ID]; !exists {
		v.itemOrder = append(v.itemOrder, item.ID)
	}
	v.items[item.ID] = item
	v.mark(item.ID, unsettledChange{removed: false, quiet: !v.SnapshotDone})
}

// AppendItemText extends an existing item's content.text.
func (v *RemoteView) AppendItemText(id, text string) error {
	item, ok := v.items[id]
	if !ok {
		return fmt.Errorf("delta appended text to unknown item %q", id)
	}
	newContent := make(map[string]any, len(item.Content)+1)
	for k, val := range item.Content {
		newContent[k] = val
	}
	cur, _ := newContent["text"].(string)
	newContent["text"] = cur + text
	item.Content = newContent
	v.UpsertItem(item)
	return nil
}

// RemoveItem marks an item removed and queues a withdrawal notice if the model previously saw it.
func (v *RemoteView) RemoveItem(id string) {
	last, ok := v.items[id]
	delete(v.items, id)
	var prev any
	if ok {
		prev = last
	}
	v.forget(id, prev)
}

// UpsertComment inserts or updates a delivered comment.
func (v *RemoteView) UpsertComment(comment delta.WatchComment) {
	key := commentKey(comment.ID)
	delete(v.removed, key)
	if _, exists := v.comments[comment.ID]; !exists {
		v.commentOrder = append(v.commentOrder, comment.ID)
	}
	v.comments[comment.ID] = comment
	v.mark(key, unsettledChange{removed: false, quiet: !v.SnapshotDone})
}

// RemoveComment marks a comment removed.
func (v *RemoteView) RemoveComment(id string) {
	last, ok := v.comments[id]
	delete(v.comments, id)
	var prev any
	if ok {
		prev = last
	}
	v.forget(commentKey(id), prev)
}

func (v *RemoteView) forget(key string, last any) {
	v.removed[key] = struct{}{}
	v.mark(key, unsettledChange{removed: true, last: last, quiet: false})
}

func (v *RemoteView) mark(id string, change unsettledChange) {
	if _, exists := v.unsettled[id]; !exists {
		v.unsettledSeq = append(v.unsettledSeq, id)
	}
	v.unsettled[id] = change
}

// OrderedItems returns all currently known items ordered by `after_id` chains,
// preserving arrival order for roots or unresolved predecessors.
func (v *RemoteView) OrderedItems() []delta.WatchItem {
	if len(v.items) == 0 {
		return nil
	}
	children := make(map[string][]string)
	var roots []string
	for _, id := range v.itemOrder {
		it, ok := v.items[id]
		if !ok {
			continue
		}
		if it.AfterID == nil || *it.AfterID == "" {
			roots = append(roots, id)
			continue
		}
		if _, parentExists := v.items[*it.AfterID]; !parentExists {
			// Retain unresolved predecessor items in arrival order until predecessor arrives.
			roots = append(roots, id)
			continue
		}
		children[*it.AfterID] = append(children[*it.AfterID], id)
	}

	visited := make(map[string]bool, len(v.items))
	out := make([]delta.WatchItem, 0, len(v.items))
	var walk func(id string)
	walk = func(id string) {
		if visited[id] {
			return
		}
		visited[id] = true
		if it, ok := v.items[id]; ok {
			out = append(out, it)
		}
		for _, ch := range children[id] {
			walk(ch)
		}
	}
	for _, r := range roots {
		walk(r)
	}
	// Safety pass in case of cycles.
	for _, id := range v.itemOrder {
		if !visited[id] {
			walk(id)
		}
	}
	return out
}

// EndSnapshot finalizes the initial `live` snapshot, computing the 400k-char budget
// and reconciling items that were removed while disconnected.
func (v *RemoteView) EndSnapshot() {
	v.SnapshotDone = true

	// Build unseen snapshot entries in `after_id` order for items, followed by comments.
	type unseenEntry struct {
		id    string
		text  string
		drawn bool
	}
	var unseen []unseenEntry
	ordered := v.OrderedItems()
	for _, item := range ordered {
		change, ok := v.unsettled[item.ID]
		if !ok || !change.quiet {
			continue
		}
		if _, known := v.Ledger.Items[item.ID]; known {
			continue
		}
		if item.Open {
			continue
		}
		rendered := RenderItem(item, v.Thread, false)
		if rendered == "" {
			continue
		}
		unseen = append(unseen, unseenEntry{
			id:    item.ID,
			text:  rendered,
			drawn: IsDrawnItem(item),
		})
	}
	for _, cid := range v.commentOrder {
		c, ok := v.comments[cid]
		if !ok {
			continue
		}
		key := commentKey(cid)
		change, ok := v.unsettled[key]
		if !ok || !change.quiet {
			continue
		}
		if _, known := v.Ledger.Items[key]; known {
			continue
		}
		rendered := RenderComment(c, v.commentTarget(c), v.Thread, false, v.commentParent(c))
		if rendered == "" {
			continue
		}
		unseen = append(unseen, unseenEntry{
			id:    key,
			text:  rendered,
			drawn: true,
		})
	}

	used := 0
	kept := len(unseen)
	for kept > 0 && (kept == len(unseen) || used+len(unseen[kept-1].text) <= v.Budget) {
		kept--
		used += len(unseen[kept].text)
	}

	v.omitting = nil
	v.omitted = make(map[string]struct{})
	for _, e := range unseen[:kept] {
		v.omitting = append(v.omitting, e.id)
		v.omitted[e.id] = struct{}{}
	}

	var drawnKept []string
	drawnTotal := 0
	for _, e := range unseen {
		if !e.drawn {
			continue
		}
		drawnTotal++
		if _, isOmitted := v.omitted[e.id]; !isOmitted {
			drawnKept = append(drawnKept, e.id)
		}
	}
	v.tail = make(map[string]struct{})
	startTail := 0
	if len(drawnKept) > SnapshotTailCount {
		startTail = len(drawnKept) - SnapshotTailCount
	}
	for _, id := range drawnKept[startTail:] {
		v.tail[id] = struct{}{}
	}
	v.hidden = drawnTotal - len(v.tail)
	v.hiddenOmitted = 0
	for _, e := range unseen {
		if e.drawn {
			if _, isOmitted := v.omitted[e.id]; isOmitted {
				v.hiddenOmitted++
			}
		}
	}

	// Reconcile items previously shown to the agent that no longer exist on reconnect.
	knownIDs := make([]string, 0, len(v.Ledger.Items))
	for id := range v.Ledger.Items {
		knownIDs = append(knownIDs, id)
	}
	sort.Strings(knownIDs)
	for _, id := range knownIDs {
		if cid, isComment := keyedComment(id); isComment {
			if _, ok := v.comments[cid]; !ok {
				v.mark(id, unsettledChange{removed: true, quiet: false})
			}
		} else if _, ok := v.items[id]; !ok {
			v.mark(id, unsettledChange{removed: true, quiet: false})
		}
	}
}

// DrainPending returns all settled rows not yet injected into the model context and commits them to Ledger.
func (v *RemoteView) DrainPending() []RenderedRow {
	if !v.SnapshotDone {
		return nil
	}
	var rows []RenderedRow

	if len(v.omitting) > 0 {
		omits := v.omitting
		v.omitting = nil
		row := RenderedRow{
			ID:           "delta:omitted",
			Text:         OmittedItemsRow(len(omits), v.Thread),
			UserMarkdown: fmt.Sprintf("*Continuing shared Delta thread (`%d` earlier items omitted; use `delta_read_history` to inspect older messages).*", len(omits)),
			Omits:        omits,
		}
		v.commit(row)
		rows = append(rows, row)
	}

	// Process unsettled entries in deterministic order: items by `after_id`, then removals/comments in arrival order.
	queue := v.orderedUnsettledKeys()
	var remaining []string
	for _, id := range queue {
		change, ok := v.unsettled[id]
		if !ok {
			continue
		}
		delete(v.unsettled, id)

		known, hasKnown := v.Ledger.Items[id]
		if _, isOmitted := v.omitted[id]; isOmitted || known == OmittedMarker {
			if known == OmittedMarker && change.removed {
				delete(v.Ledger.Items, id)
			}
			continue
		}

		if cid, isComment := keyedComment(id); isComment {
			row := v.buildCommentRow(id, cid, change, known, hasKnown)
			if row != nil {
				v.commit(*row)
				rows = append(rows, *row)
			}
			continue
		}

		item, exists := v.items[id]
		if change.removed || !exists {
			if change.removed && hasKnown {
				var prev *delta.WatchItem
				if p, ok := change.last.(delta.WatchItem); ok {
					prev = &p
				}
				row := RenderedRow{
					ID:   id,
					Text: RemovedItemRow(id, prev),
				}
				v.commit(row)
				rows = append(rows, row)
			}
			continue
		}

		if item.Open {
			// Keep open items unsettled until completed (`open: false`).
			v.unsettled[id] = change
			remaining = append(remaining, id)
			continue
		}

		fp := ItemFingerprint(item)
		if hasKnown && fp == known {
			continue
		}

		text := RenderItem(item, v.Thread, hasKnown)
		if text == "" {
			continue
		}

		var md string
		if !hasKnown && IsDrawnItem(item) && (!change.quiet || v.inTail(id)) {
			md = itemMarkdownBanner(item)
		}

		row := RenderedRow{
			ID:           id,
			Text:         text,
			UserMarkdown: md,
			Fingerprint:  fp,
			Quiet:        !hasKnown && change.quiet,
		}
		v.commit(row)
		rows = append(rows, row)
	}
	v.unsettledSeq = remaining
	return rows
}

func (v *RemoteView) orderedUnsettledKeys() []string {
	ordered := v.OrderedItems()
	seen := make(map[string]bool, len(v.unsettled))
	var out []string
	for _, it := range ordered {
		if _, ok := v.unsettled[it.ID]; ok {
			seen[it.ID] = true
			out = append(out, it.ID)
		}
	}
	for _, id := range v.unsettledSeq {
		if !seen[id] {
			if _, ok := v.unsettled[id]; ok {
				seen[id] = true
				out = append(out, id)
			}
		}
	}
	return out
}

func (v *RemoteView) buildCommentRow(key, cid string, change unsettledChange, known string, hasKnown bool) *RenderedRow {
	comment, exists := v.comments[cid]
	if change.removed || !exists {
		if change.removed && hasKnown {
			var prev *delta.WatchComment
			if p, ok := change.last.(delta.WatchComment); ok {
				prev = &p
			}
			return &RenderedRow{
				ID:   key,
				Text: RemovedCommentRow(cid, prev),
			}
		}
		return nil
	}
	target := v.commentTarget(comment)
	fp := CommentFingerprint(comment, target)
	if hasKnown && fp == known {
		return nil
	}
	text := RenderComment(comment, target, v.Thread, hasKnown, v.commentParent(comment))
	if text == "" {
		return nil
	}
	var md string
	if !hasKnown && (!change.quiet || v.inTail(key)) {
		md = fmt.Sprintf("**[Delta comment — %s]** %s", CommentAuthor(comment), strings.TrimSpace(comment.Text))
	}
	return &RenderedRow{
		ID:           key,
		Text:         text,
		UserMarkdown: md,
		Fingerprint:  fp,
		Quiet:        !hasKnown && change.quiet,
	}
}

func (v *RemoteView) commit(row RenderedRow) {
	for _, id := range row.Omits {
		v.Ledger.Items[id] = OmittedMarker
	}
	if row.Fingerprint != "" {
		v.Ledger.Items[row.ID] = row.Fingerprint
	} else {
		delete(v.Ledger.Items, row.ID)
	}
}

func (v *RemoteView) inTail(id string) bool {
	_, ok := v.tail[id]
	return ok
}

func (v *RemoteView) commentParent(c delta.WatchComment) *delta.WatchComment {
	if c.AfterID == nil || *c.AfterID == "" {
		return nil
	}
	if p, ok := v.comments[*c.AfterID]; ok {
		return &p
	}
	return nil
}

func (v *RemoteView) commentTarget(c delta.WatchComment) *delta.WatchCommentTarget {
	if c.Chain == c.ID {
		return c.Target
	}
	if root, ok := v.comments[c.Chain]; ok {
		return root.Target
	}
	return c.Target
}

func commentKey(id string) string {
	return "comment:" + id
}

func keyedComment(key string) (string, bool) {
	if strings.HasPrefix(key, "comment:") {
		return strings.TrimPrefix(key, "comment:"), true
	}
	return "", false
}

// ItemAuthor returns the human-readable author of a WatchItem.
func ItemAuthor(item delta.WatchItem) string {
	if item.Author != nil && item.Author.Name != nil && strings.TrimSpace(*item.Author.Name) != "" {
		return sanitizeText(*item.Author.Name)
	}
	if item.Kind == "user_message" {
		return "Someone in Delta"
	}
	return "Delta agent"
}

// IsDrawnItem reports whether an item is surfaced in human-facing banners.
func IsDrawnItem(item delta.WatchItem) bool {
	switch item.Kind {
	case "user_message", "agent_message", "cross_agent_message", "subthread_event", "land_result":
		t, _ := item.Content["text"].(string)
		return strings.TrimSpace(t) != ""
	case "tool_call":
		return true
	default:
		return false
	}
}

// ItemFingerprint computes a deterministic 8-byte hex SHA-256 fingerprint of item kind+content.
func ItemFingerprint(item delta.WatchItem) string {
	return shortHash(map[string]any{
		"kind":    item.Kind,
		"content": item.Content,
	})
}

// CommentFingerprint computes a deterministic 8-byte hex SHA-256 fingerprint for a comment.
func CommentFingerprint(c delta.WatchComment, target *delta.WatchCommentTarget) string {
	var shown any = target
	if target != nil && target.Kind == "transcript" {
		cp := *target
		cp.ItemID = nil
		shown = cp
	}
	return shortHash(map[string]any{
		"text":      c.Text,
		"target":    shown,
		"chain":     c.Chain,
		"routed_to": c.RoutedTo,
	})
}

func shortHash(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// RenderItem formats a completed WatchItem for injection into Antigravity's model context.
// Thinking (`agent_thought`) and `unknown` items are intentionally excluded from model context.
func RenderItem(item delta.WatchItem, thread string, edited bool) string {
	if item.Kind == "unknown" || item.Kind == "agent_thought" {
		return ""
	}
	var label, body string
	if item.Kind == "tool_call" {
		tool := item.Content
		name := firstNonEmptyStr(tool["title"], tool["name"], "tool")
		statusStr := ""
		if st, ok := tool["status"].(string); ok && st != "" {
			statusStr = " (" + st + ")"
		}
		label = "tool call " + singleLine(name) + statusStr
		var sections []string
		if rawIn, ok := tool["rawInput"]; ok && rawIn != nil {
			b, _ := json.Marshal(rawIn)
			sections = append(sections, "Input: "+clipForModel(string(b), 2_000, thread))
		}
		hasContentOutput := false
		if entries, ok := tool["content"].([]any); ok {
			for _, raw := range entries {
				entry, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				switch entry["type"] {
				case "diff":
					patch := firstNonEmptyStr(entry["patch"], entry["newText"], "")
					path := firstNonEmptyStr(entry["path"], "a file")
					if strings.TrimSpace(patch) != "" {
						hasContentOutput = true
					}
					sections = append(sections, fmt.Sprintf("Changed %s:\n%s", path, clipForModel(patch, SectionLimit, thread)))
				case "terminal":
					tid := firstNonEmptyStr(entry["terminalId"], "")
					sections = append(sections, strings.TrimSpace("Terminal "+tid))
				case "content":
					if blk, ok := entry["content"].(map[string]any); ok {
						if blk["type"] == "text" {
							if txt, ok := blk["text"].(string); ok {
								if strings.TrimSpace(txt) != "" {
									hasContentOutput = true
									sections = append(sections, clipForModel(txt, SectionLimit, thread))
								}
								continue
							}
						}
						b, _ := json.Marshal(blk)
						s := strings.TrimSpace(string(b))
						if s != "" && s != "null" && s != "{}" {
							hasContentOutput = true
							sections = append(sections, clipForModel(string(b), SectionLimit, thread))
						}
					}
				}
			}
		}
		if !hasContentOutput {
			if rawOut, ok := tool["rawOutput"]; ok && rawOut != nil {
				if s, ok := rawOut.(string); ok {
					if strings.TrimSpace(s) != "" {
						sections = append(sections, "Output:\n"+clipForModel(s, SectionLimit, thread))
					}
				} else {
					b, _ := json.Marshal(rawOut)
					s := strings.TrimSpace(string(b))
					if s != "" && s != "null" && s != "{}" && s != "[]" {
						sections = append(sections, "Output:\n"+clipForModel(string(b), SectionLimit, thread))
					}
				}
			}
		}
		body = strings.Join(sections, "\n")
	} else {
		label = strings.ReplaceAll(item.Kind, "_", " ")
		txt, _ := item.Content["text"].(string)
		details := make(map[string]any)
		for k, val := range item.Content {
			if txt != "" && k == "text" {
				continue
			}
			details[k] = val
		}
		var parts []string
		if txt != "" {
			parts = append(parts, txt)
		}
		if len(details) > 0 {
			b, _ := json.Marshal(details)
			parts = append(parts, clipForModel(string(b), SectionLimit, thread))
		}
		body = strings.Join(parts, "\n")
	}

	body = strings.TrimSpace(sanitizeText(body))
	if body == "" {
		return ""
	}
	var header string
	if edited {
		header = fmt.Sprintf("[Delta] %s changed an earlier %s (item %s); it now reads:", ItemAuthor(item), label, item.ID)
	} else {
		header = fmt.Sprintf("[Delta] %s, %s (item %s):", ItemAuthor(item), label, item.ID)
	}
	return clipForModel(header+"\n"+body, RowLimit, thread)
}

// CommentAuthor formats the comment creator and any co-authors.
func CommentAuthor(c delta.WatchComment) string {
	creator := ""
	if c.Author.Name != nil {
		creator = strings.TrimSpace(sanitizeText(*c.Author.Name))
	}
	if creator == "" {
		if c.Agent {
			creator = "Delta agent"
		} else {
			creator = "Someone in Delta"
		}
	}
	authors := []string{creator}
	for _, co := range c.CoAuthors {
		if co.Name == nil {
			continue
		}
		n := strings.TrimSpace(sanitizeText(*co.Name))
		if n != "" && n != creator {
			authors = append(authors, n)
		}
	}
	return strings.Join(authors, ", ")
}

// RenderComment formats a comment in Delta's `<comments>` XML envelope.
func RenderComment(c delta.WatchComment, target *delta.WatchCommentTarget, thread string, edited bool, parent *delta.WatchComment) string {
	text := strings.TrimSpace(sanitizeText(c.Text))
	if text == "" {
		return ""
	}
	author := CommentAuthor(c)
	reply := c.Chain != c.ID
	label := "comment"
	if reply {
		label = "reply to a comment"
	}
	header := fmt.Sprintf("[Delta] %s, %s (comment %s):", author, label, c.ID)
	if edited {
		header = fmt.Sprintf("[Delta] %s changed an earlier %s (comment %s); it now reads:", author, label, c.ID)
	}

	lines := []string{header}
	if c.RoutedTo != nil && *c.RoutedTo != "" {
		lines = append(lines, fmt.Sprintf("It was sent to the Delta subthread %s, not to you.", *c.RoutedTo))
	}
	lines = append(lines, "<comments>")
	if target != nil {
		switch target.Kind {
		case "file":
			lines = append(lines, fmt.Sprintf("  <file>%s</file>", html.EscapeString(target.Path)))
			if ctxText := formatCommentRegions(target.Regions); ctxText != "" {
				lines = append(lines, "  <context>", clipForModel(html.EscapeString(ctxText), SectionLimit, thread), "  </context>")
			}
			if target.Selected != nil && *target.Selected != "" {
				lines = append(lines, fmt.Sprintf("  <selected>%s</selected>", html.EscapeString(clipForModel(*target.Selected, SectionLimit, thread))))
			}
		case "transcript":
			if strings.TrimSpace(target.Quote) != "" {
				lines = append(lines, fmt.Sprintf("  <context><quote>%s</quote></context>", html.EscapeString(clipForModel(strings.TrimSpace(sanitizeText(target.Quote)), SectionLimit, thread))))
			}
		}
	}
	if reply && parent != nil {
		if pText := strings.TrimSpace(sanitizeText(parent.Text)); pText != "" {
			lines = append(lines, fmt.Sprintf("  <comment from=%q>%s</comment>", CommentAuthor(*parent), html.EscapeString(clipForModel(pText, SectionLimit, thread))))
		}
	}
	lines = append(lines, fmt.Sprintf("  <comment from=%q>%s</comment>", author, html.EscapeString(text)), "</comments>")
	return clipForModel(strings.Join(lines, "\n"), RowLimit, thread)
}

func formatCommentRegions(regions []delta.WatchCommentRegion) string {
	var out []string
	for _, r := range regions {
		mark := " "
		switch r.Status {
		case "added":
			mark = "+"
		case "deleted":
			mark = "-"
		}
		for idx, line := range strings.Split(sanitizeText(r.Text), "\n") {
			out = append(out, fmt.Sprintf("%d %s %s", r.FirstLine+idx, mark, line))
		}
	}
	return strings.Join(out, "\n")
}

// OmittedItemsRow formats the placeholder explaining how to read omitted older items.
func OmittedItemsRow(count int, thread string) string {
	plural := "s"
	verb := "were"
	if count == 1 {
		plural = ""
		verb = "was"
	}
	return fmt.Sprintf(
		"[Delta] %d earlier item%s of this shared thread (messages, tool calls and comments) %s left out of your context to save room; the newest ones follow. "+
			"If you need them, read them with the `delta_read_history` MCP tool (thread %q, format \"messages\", messages \"1-20\"; page forward 21-40, ...).",
		count, plural, verb, thread,
	)
}

// RemovedItemRow notifies the agent that an earlier item was deleted from Delta.
func RemovedItemRow(id string, prev *delta.WatchItem) string {
	from := ""
	if prev != nil {
		from = " from " + ItemAuthor(*prev)
	}
	return fmt.Sprintf("[Delta] An earlier item (item %s)%s was removed from the shared thread; disregard it.", id, from)
}

// RemovedCommentRow notifies the agent that an earlier comment was withdrawn.
func RemovedCommentRow(id string, prev *delta.WatchComment) string {
	from := ""
	if prev != nil {
		from = " from " + CommentAuthor(*prev)
	}
	return fmt.Sprintf("[Delta] An earlier comment (comment %s)%s was withdrawn from the shared thread; disregard it.", id, from)
}

func itemMarkdownBanner(item delta.WatchItem) string {
	author := ItemAuthor(item)
	if item.Kind == "tool_call" {
		name := firstNonEmptyStr(item.Content["title"], item.Content["name"], "tool")
		return fmt.Sprintf("**[Delta — %s]** ran `%s`", author, singleLine(name))
	}
	txt, _ := item.Content["text"].(string)
	txt = strings.TrimSpace(sanitizeText(txt))
	if len(txt) > DisplayLimit {
		txt = txt[:DisplayLimit] + "…"
	}
	return fmt.Sprintf("**[Delta — %s]** %s", author, txt)
}

func clipForModel(text string, limit int, thread string) string {
	if len(text) <= limit {
		return text
	}
	end := limit
	for end > 0 && (text[end]&0xC0) == 0x80 {
		end--
	}
	return fmt.Sprintf("%s\n[... %d more characters not shown. Read the full text with `delta_read_history` (thread %q, format \"messages\", messages \"1-20\").]",
		text[:end], len(text)-end, thread)
}

func sanitizeText(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\t' || (r >= 0x20 && r != 0x7f) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func singleLine(s string) string {
	return strings.Join(strings.Fields(sanitizeText(s)), " ")
}

func firstNonEmptyStr(vals ...any) string {
	for _, v := range vals {
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}
