package pi_subagents

// Completion notifications (the original's runs/background/notify.ts and completion-batcher.ts): an async completion or
// a steer reply is delivered to the session as a `subagent-notify` message with triggerTurn — the "native completion
// notification" its tool description promises ("Pi will wake you through the native completion notification when this
// subagent completes or needs attention"). Successful completions batch briefly so siblings that finish together arrive
// as one grouped message; failures, pauses and stops bypass the batcher and deliver at once. The message is the
// original's formatSingleCompletion/formatGroupedCompletion. Each notice carries its run's completion handoff
// (handoff.go): batching and sending decide delivery only, while the worker lease closes on parent takeover,
// failure/cleanup or the bounded fallback.

import (
	"fmt"
	"strings"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// subagentNotifyType is the custom message type every completion notice is delivered as (extension.go's sendMessage).
const subagentNotifyType = "subagent-notify"

// the original's completion-batcher.ts defaults (its straggler windows are not ported)
var (
	completionDebounce = 150 * time.Millisecond
	completionMaxWait  = 1 * time.Second
)

// the result preview bound (its CHILD_OUTPUT_PREVIEW_MAX_BYTES and PREVIEW_TRUNCATION_MARKER)
const (
	completionPreviewBytes = 4 * 1024
	completionTruncation   = "...[preview truncated]"
)

// completionNotice is one settled turn as its notification shows it (the original's SubagentNotifyDetails for a direct
// run; the port has no workflow receipts, child outputs or watchdog blockers).
type completionNotice struct {
	kind    string // "Background task" (a detached launch) or "Detached foreground task" (a steer turn)
	status  string // "completed", "failed", "paused", "stopped"
	agent   string
	info    string // the header's parenthetical (task indexes, children running; the port: steer replies)
	preview string // the result preview
	session string // the child's session file, when it has one
	display bool   // shown in the transcript (the port renders every notice; see notifyRenderer)
	// handoff is the worker-lease lifecycle this notice owns (handoff.go).
	// nil for a direct notifier unit test with no activity controller.
	handoff *completionHandoff
}

// formatSingleCompletion is the original's formatSingleCompletion for one direct run.
func formatSingleCompletion(n completionNotice) string {
	lines := []string{
		fmt.Sprintf("%s %s: **%s**%s", n.kind, n.status, n.agent, n.info),
		"",
		n.preview,
	}
	if n.session != "" {
		lines = append(lines, "", "Session: "+n.session)
	}
	return strings.Join(lines, "\n")
}

// formatGroupedCompletion is its formatGroupedCompletion: sibling completions delivered as one wake.
func formatGroupedCompletion(items []completionNotice) string {
	names := make([]string, len(items))
	for i, n := range items {
		names[i] = fmt.Sprintf("**%s**%s", n.agent, n.info)
	}
	blocks := []string{
		fmt.Sprintf("Background tasks completed (%d): %s", len(items), strings.Join(names, ", ")),
		"",
	}
	for i, n := range items {
		blocks = append(blocks, fmt.Sprintf("%d. %s%s", i+1, n.agent, n.info), n.preview)
		if n.session != "" {
			blocks = append(blocks, "Session: "+n.session)
		}
		blocks = append(blocks, "")
	}
	return strings.TrimRight(strings.Join(blocks, "\n"), "\n")
}

// completionPreview bounds a result preview (its truncateUtf8Head), naming an empty one as it does.
func completionPreview(text string) string {
	text = strings.TrimRight(sanitizeDisplay(text), "\n")
	if strings.TrimSpace(text) == "" {
		return "(no output)"
	}
	if len(text) > completionPreviewBytes {
		cut := completionPreviewBytes - len(completionTruncation)
		for cut > 0 && text[cut]&0xc0 == 0x80 {
			cut-- // keep UTF-8 whole
		}
		text = text[:cut] + completionTruncation
	}
	return text
}

// notifyRenderer draws a completion notice in the transcript as one compact line — ● summary, the kcode-shell
// rendering — the notice's header with its markdown emphasis dropped, cut to width. The original's renderer is a
// richer icon/preview card; the port renders every notice (a divergence from its sendCompletion display rule, which
// keeps a plain background success out of the transcript) and keeps that rendering to a single line.
func notifyRenderer(_ sdk.Context, message map[string]any, _ sdk.MessageRenderOptions, width int) ([]string, error) {
	content, _ := message["content"].(string)
	header, _, _ := strings.Cut(content, "\n")
	line := "● " + oneLine(strings.ReplaceAll(header, "**", ""))
	if width > 0 && len([]rune(line)) > width {
		line = truncateRunes(line, width-1)
	}
	return []string{line}, nil
}

// completionNotifier delivers notices to the session and batches sibling successes (its completion-batcher: a short
// debounce and a max wait measured from the first held item).
type completionNotifier struct {
	mu      sync.Mutex
	rt      *subagentRuntime // owning runtime for handoff ownership; nil in formatting tests
	send    func(content string, display bool) error
	pending []completionNotice
	timer   *time.Timer
	firstAt time.Time
	epoch   uint64
	// debounce and maxWait override the legacy package timing knobs for this
	// notifier instance; zero keeps the package defaults.
	debounce time.Duration
	maxWait  time.Duration
}

// setBatchWindow sets this notifier instance's debounce and max wait without
// mutating the package-global legacy timing knobs used by older tests.
func (c *completionNotifier) setBatchWindow(debounce, maxWait time.Duration) {
	c.mu.Lock()
	c.debounce, c.maxWait = debounce, maxWait
	c.mu.Unlock()
}

func (c *completionNotifier) batchWindowLocked() (debounce, maxWait time.Duration) {
	debounce, maxWait = c.debounce, c.maxWait
	if debounce <= 0 {
		debounce = completionDebounce
	}
	if maxWait <= 0 {
		maxWait = completionMaxWait
	}
	return debounce, maxWait
}

// reset cancels held successes and installs send for the next notifier
// generation: a previous session's debounced batch can never reach a
// replacement session's sender.
func (c *completionNotifier) reset(send func(content string, display bool) error) {
	c.mu.Lock()
	c.epoch++
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.pending = nil
	c.firstAt = time.Time{}
	c.send = send
	c.mu.Unlock()
}

// completions is the default runtime's notifier (runtime.go owns per-instance notifiers).
var completions completionNotifier

// deliver records one settled turn. A success waits briefly for siblings; anything else flushes held successes and
// sends at once (the original: failures and attention signals never wait behind a batch).
func (c *completionNotifier) deliver(n completionNotice) {
	c.mu.Lock()
	epoch := c.epoch
	c.mu.Unlock()
	if n.status != "completed" {
		c.flushEpoch(epoch)
		c.emitFor(epoch, []completionNotice{n})
		return
	}
	c.mu.Lock()
	if c.epoch != epoch {
		c.mu.Unlock()
		return // the session was replaced or shut down while this notice was queued
	}
	if len(c.pending) == 0 {
		c.firstAt = time.Now()
	}
	c.pending = append(c.pending, n)
	debounce, maxWait := c.batchWindowLocked()
	wait := debounce
	if left := maxWait - time.Since(c.firstAt); left < wait {
		wait = left
	}
	if wait <= 0 {
		held := c.pending
		c.pending = nil
		c.mu.Unlock()
		c.emitFor(epoch, held)
		return
	}
	if c.timer == nil {
		c.timer = time.AfterFunc(wait, func() { c.flushEpoch(epoch) })
	}
	c.mu.Unlock()
}

// flush delivers any held successes at once (its batcher's flush).
func (c *completionNotifier) flush() {
	c.mu.Lock()
	epoch := c.epoch
	c.mu.Unlock()
	c.flushEpoch(epoch)
}

func (c *completionNotifier) flushEpoch(epoch uint64) {
	c.mu.Lock()
	if c.epoch != epoch {
		c.mu.Unlock()
		return
	}
	held := c.pending
	c.pending = nil
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.mu.Unlock()
	c.emitFor(epoch, held)
}

// emit sends one message for the group.
func (c *completionNotifier) emit(items []completionNotice) {
	c.mu.Lock()
	epoch := c.epoch
	c.mu.Unlock()
	c.emitFor(epoch, items)
}

func (c *completionNotifier) emitFor(epoch uint64, items []completionNotice) {
	if len(items) == 0 {
		return
	}
	c.mu.Lock()
	if c.epoch != epoch {
		c.mu.Unlock()
		return // a replacement session owns the notifier now
	}
	send := c.send
	rt := c.rt
	c.mu.Unlock()
	if send == nil {
		if rt != nil {
			rt.failHandoffSend(items) // nil sender: never leak a worker lease
		}
		return // a session that is gone keeps only the fleet views
	}

	// Register every pending handoff before calling sendMessage: the host
	// may start the parent turn reentrantly or on another goroutine before
	// send returns, and a stale/generation-closed item is dropped here.
	prepared := items
	if rt != nil {
		prepared = rt.beginHandoffSend(items)
		if len(prepared) == 0 {
			return
		}
	}

	// A replacement between preparation and send must not deliver to the
	// new session nor leave the prepared handoffs holding leases.
	c.mu.Lock()
	if c.epoch != epoch {
		c.mu.Unlock()
		closePreparedHandoffs(rt, prepared, handoffClosedGeneration)
		return
	}
	send = c.send
	c.mu.Unlock()
	if send == nil {
		failPreparedHandoffs(rt, prepared)
		return
	}

	content, display := formatSingleCompletion(prepared[0]), prepared[0].display
	if len(prepared) > 1 {
		content = formatGroupedCompletion(prepared)
		display = false
		for _, n := range prepared {
			display = display || n.display
		}
	}
	err := send(content, display) // delivery is best-effort; the registry still holds every result
	if rt == nil {
		return
	}
	if err != nil {
		rt.failHandoffSend(prepared)
		return
	}
	rt.completeHandoffSend(prepared)
}

// closePreparedHandoffs closes handoffs that were registered for a send that
// a replacement invalidated before calling the host.
func closePreparedHandoffs(rt *subagentRuntime, items []completionNotice, reason handoffCloseReason) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	var leases []ActivityLease
	for _, item := range items {
		if item.handoff == nil || item.handoff.phase == handoffClosed {
			continue
		}
		if lease := rt.closeHandoffLocked(item.handoff, reason); lease != nil {
			leases = append(leases, lease)
		}
	}
	rt.mu.Unlock()
	closeActivityLeases(leases)
}

// failPreparedHandoffs closes handoffs whose send could not run.
func failPreparedHandoffs(rt *subagentRuntime, items []completionNotice) {
	if rt == nil {
		return
	}
	rt.failHandoffSend(items)
}
