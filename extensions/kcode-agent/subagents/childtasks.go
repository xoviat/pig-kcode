package pi_subagents

// A child's background tasks, observed through the Package's link. The
// parent's completion gate is one long-lived operation: the child subscribes
// to its shell's status events and waits for an agent turn to settle with no
// background tasks running. There is no status polling loop. Both ends retain
// deadlines, and cancelling the run closes the operation connection to wake the
// wait.
//
// The gate's state belongs to one extension instance (subagentRuntime.bg):
// under PiG gh-839 sibling logical sessions may share a cell process.

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

const (
	bgStatusChannel          = "kcode-shell:status"
	bgStatusRequest          = "kcode-shell:status.request"
	childTasksTransportLimit = 3 * time.Second

	// bgStopAllOperation asks a child's own runtime to terminate every
	// kcode-shell job for that logical session at a deadline checkpoint. The
	// child runtime asks its shell over the link event pair below and waits
	// boundedly for the shell's acknowledgement; no model tool call is used.
	bgStopAllOperation   = "bg-stop-all"
	bgStopAllChannel     = "kcode-shell:tasks.stop-all"
	bgStopAllDoneChannel = "kcode-shell:tasks.stop-all.done"
)

// childTasksWait bounds the event-driven completion gate. The operation's
// network deadline includes a small amount of transport headroom.
var childTasksWait = 10 * time.Minute

// childStopAllWait bounds a child runtime's wait for its shell to acknowledge
// the emergency task stop; childStopAllTransportLimit bounds the parent's link
// operation (including the fallback operation connection).
var (
	childStopAllWait           = time.Second
	childStopAllTransportLimit = 1500 * time.Millisecond
)

var childStopAllSeq atomic.Uint64

// backgroundGate is one session instance's shell-status view for the
// completion gate. -1 means subscribed but no shell status has arrived.
type backgroundGate struct {
	mu             sync.Mutex
	linkSess       *link.Session
	off            func()
	disconnectOff  func()
	running        int
	active         bool
	changed        chan struct{}
	agentActive    bool
	settledClean   bool
	settledUnknown bool
}

func newBackgroundGate() *backgroundGate {
	return &backgroundGate{running: -1, changed: make(chan struct{})}
}

// defaultBackground is the default runtime's gate (package tests and the legacy
// RPC compatibility path).
var defaultBackground = newBackgroundGate()

// Agent lifecycle events: a gate releases only after an agent_settled event
// observed with zero running tasks (or after an unknown settle is answered by
// a zero snapshot while the session stays idle). A task draining while the
// session is already idle does not open the gate: its notification is about to
// start a new turn, which must settle before the parent can be told the child
// completed.
func init() {
	extensionHooks = append(extensionHooks, func(e *sdk.Extension, rt *subagentRuntime) {
		e.OnEvent(sdk.EventAgentStart, func(sdk.Context, map[string]any) (any, error) {
			rt.bg.noteAgentStart()
			return nil, nil
		})
		e.OnEvent(sdk.EventAgentSettled, func(sdk.Context, map[string]any) (any, error) {
			rt.bg.noteAgentSettled()
			return nil, nil
		})
	})
}

func (g *backgroundGate) noteAgentStart() {
	g.mu.Lock()
	g.agentActive = true
	g.settledClean, g.settledUnknown = false, false
	g.signalLocked()
	g.mu.Unlock()
}

func (g *backgroundGate) noteAgentSettled() {
	g.mu.Lock()
	g.agentActive = false
	switch {
	case g.active && g.running == 0:
		g.settledClean, g.settledUnknown = true, false
	case g.active && g.running < 0:
		g.settledClean, g.settledUnknown = false, true
	default:
		g.settledClean, g.settledUnknown = false, false
	}
	g.signalLocked()
	g.mu.Unlock()
}

func (g *backgroundGate) noteBackgroundStatus(running int) {
	g.mu.Lock()
	g.running = running
	g.active = true
	if running != 0 {
		g.settledClean, g.settledUnknown = false, false
	} else if !g.agentActive && g.settledUnknown {
		g.settledClean, g.settledUnknown = true, false
	}
	g.signalLocked()
	g.mu.Unlock()
}

// signalLocked broadcasts one status transition by closing the current
// generation's channel. Waiters never need to wake periodically.
func (g *backgroundGate) signalLocked() {
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *backgroundGate) bind(sess *link.Session) {
	g.mu.Lock()
	prev, prevDisconnect := g.off, g.disconnectOff
	g.linkSess = sess
	g.off, g.disconnectOff = nil, nil
	g.running = -1
	g.active = true
	g.agentActive, g.settledClean, g.settledUnknown = false, false, false
	g.signalLocked()
	g.mu.Unlock()
	if prev != nil {
		prev()
	}
	if prevDisconnect != nil {
		prevDisconnect()
	}
	on := func(channel string, fn func(any)) func() {
		if sess != nil {
			return sess.On(channel, fn)
		}
		return link.On(channel, fn)
	}
	off := on(bgStatusChannel, func(data any) {
		m, ok := data.(map[string]any)
		if !ok {
			return
		}
		if ev, _ := m["event"].(string); ev != "status" {
			return
		}
		running, ok := m["running"].(float64)
		if !ok || running < 0 {
			return
		}
		g.noteBackgroundStatus(int(running))
	})
	disconnect := on(link.ShellDisconnectedChannel, func(any) {
		g.markDisconnected()
	})
	g.mu.Lock()
	g.off, g.disconnectOff = off, disconnect
	g.mu.Unlock()
	// Subscribe first, then make one snapshot request. Later updates are
	// pushed by kcode-shell as task state changes.
	g.emit(bgStatusRequest, map[string]any{})
}

func (g *backgroundGate) emit(channel string, data any) error {
	g.mu.Lock()
	sess := g.linkSess
	g.mu.Unlock()
	if sess != nil {
		return sess.Emit(channel, data)
	}
	return link.Emit(channel, data)
}

func (g *backgroundGate) markDisconnected() {
	g.mu.Lock()
	g.running = -1
	g.active = false
	g.settledClean, g.settledUnknown = false, false
	g.signalLocked()
	g.mu.Unlock()
}

func (g *backgroundGate) release() {
	g.mu.Lock()
	off, disconnect := g.off, g.disconnectOff
	g.off, g.disconnectOff = nil, nil
	g.linkSess = nil
	g.running = 0
	g.active = false
	g.agentActive, g.settledClean, g.settledUnknown = false, false, false
	g.signalLocked()
	g.mu.Unlock()
	if off != nil {
		off()
	}
	if disconnect != nil {
		disconnect()
	}
}

// count returns -1 while the shell's first status is still unknown. Unknown is
// deliberately not zero: a fast child must not turn a missing status into
// permission to report completion.
func (g *backgroundGate) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.running
}

// wait serves the child's side of the completion gate. It requests one fresh
// snapshot, then sleeps until the session has settled with no tasks running,
// the shell disconnects, or the timeout expires.
func (g *backgroundGate) wait(timeout time.Duration) map[string]any {
	_ = g.emit(bgStatusRequest, map[string]any{})
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		g.mu.Lock()
		running, active, clean, changed := g.running, g.active, g.settledClean, g.changed
		if g.changed == nil {
			g.changed = make(chan struct{})
			changed = g.changed
		}
		g.mu.Unlock()
		if !active || clean {
			return map[string]any{"running": max(running, 0), "known": running >= 0}
		}
		select {
		case <-changed:
		case <-timer.C:
			return map[string]any{"running": max(running, 0), "known": running >= 0, "timedOut": true}
		}
	}
}

// bindLinkOperations registers the direct child-link operation that stops this
// logical session's kcode-shell jobs. The handler is generation-fenced and
// validates that the caller is this session's delegated parent, so a stale
// session generation or another logical session cannot kill this child's jobs.
func (rt *subagentRuntime) bindLinkOperations() {
	ls := rt.linkSession()
	if ls == nil {
		return
	}
	gen := rt.currentGeneration()
	own := rt.parentSessionIDFor()
	off := ls.OnOperation(bgStopAllOperation, func(parent string, _ map[string]any) (any, error) {
		if rt.currentGeneration() != gen {
			return nil, fmt.Errorf("the session was replaced")
		}
		want := rt.delegatedParent()
		if want == "" || parent == "" || parent != want {
			return nil, fmt.Errorf("the task stop request did not come from this session's parent")
		}
		return rt.stopAllShellBackgroundTasks(own), nil
	})
	rt.mu.Lock()
	if rt.linkSess != ls {
		rt.mu.Unlock()
		off()
		return
	}
	old := rt.linkOpOff
	rt.linkOpOff = off
	rt.mu.Unlock()
	if old != nil {
		old()
	}
}

// stopChildBackgroundTasks asks the child session's runtime to terminate every
// kcode-shell job for that logical child. The child link operation opens its
// own bounded request connection to the child's link endpoint, independent of
// the completion gate's long-lived parent-to-child operation connection, so a
// busy gate cannot delay the checkpoint. Best-effort: the checkpoint steer and
// hard deadline still proceed if the child or shell is unreachable.
func (rt *subagentRuntime) stopChildBackgroundTasks(sessionID string) error {
	if sessionID == "" {
		return fmt.Errorf("the child names no session")
	}
	_, err := link.RequestChild(sessionID, rt.parentSessionIDFor(), bgStopAllOperation, map[string]any{"op": bgStopAllOperation}, childStopAllTransportLimit)
	return err
}

// stopAllShellBackgroundTasks serves the child's side of a deadline-checkpoint
// task stop: it emits one event on this session's own shell link and waits up
// to childStopAllWait for the shell's matching acknowledgement. The request is
// scoped by logical session id and request id, so a stale acknowledgement can
// never release a newer request.
func (rt *subagentRuntime) stopAllShellBackgroundTasks(sessionID string) map[string]any {
	sess := rt.linkSession()
	if sess == nil || sessionID == "" {
		return map[string]any{"stopped": 0, "known": false}
	}
	requestID := fmt.Sprintf("stop-all-%d", childStopAllSeq.Add(1))
	done := make(chan map[string]any, 1)
	offDone := sess.On(bgStopAllDoneChannel, func(data any) {
		m, ok := data.(map[string]any)
		if !ok {
			return
		}
		if id, _ := m["requestId"].(string); id != requestID {
			return
		}
		if got, _ := m["session"].(string); got != "" && got != sessionID {
			return
		}
		select {
		case done <- m:
		default:
		}
	})
	defer offDone()
	disconnected := make(chan struct{}, 1)
	offDisconnect := sess.On(link.ShellDisconnectedChannel, func(data any) {
		if m, ok := data.(map[string]any); ok {
			if got, _ := m["session"].(string); got != "" && got != sessionID {
				return
			}
		}
		select {
		case disconnected <- struct{}{}:
		default:
		}
	})
	defer offDisconnect()
	if err := sess.Emit(bgStopAllChannel, map[string]any{
		"session": sessionID, "requestId": requestID, "reason": "deadline_checkpoint",
	}); err != nil {
		return map[string]any{"stopped": 0, "known": false, "error": err.Error()}
	}
	timer := time.NewTimer(childStopAllWait)
	defer timer.Stop()
	select {
	case m := <-done:
		stopped := 0
		switch n := m["stopped"].(type) {
		case float64:
			stopped = int(n)
		case int:
			stopped = n
		}
		// The shell confirmed all jobs were terminated; record the zero now
		// while the child's turn is still running, so its settle can release
		// the completion gate after the handoff instead of waiting for status.
		rt.bg.noteBackgroundStatus(0)
		return map[string]any{"stopped": stopped, "known": true}
	case <-disconnected:
		return map[string]any{"stopped": 0, "known": false, "disconnected": true}
	case <-timer.C:
		return map[string]any{"stopped": 0, "known": false, "timedOut": true}
	}
}

// Package-level wrappers address the default runtime's gate for tests and the
// legacy RPC compatibility path.
func noteAgentStart()                                       { defaultBackground.noteAgentStart() }
func noteAgentSettled()                                     { defaultBackground.noteAgentSettled() }
func noteBackgroundStatus(n int)                            { defaultBackground.noteBackgroundStatus(n) }
func bindBackgroundStatus()                                 { defaultBackground.bind(defaultRuntime.linkSession()) }
func markBackgroundDisconnected()                           { defaultBackground.markDisconnected() }
func releaseBackgroundStatus()                              { defaultBackground.release() }
func backgroundTaskCount() int                              { return defaultBackground.count() }
func waitForBackgroundTasks(t time.Duration) map[string]any { return defaultBackground.wait(t) }

// waitForChildBackgroundTasks sends wait operations and returns true only when
// the child reports the gate satisfied (or is unreachable, already unable to
// report work; RPC shutdown then terminates the child and its job tree). It
// returns false when the run's done channel closes — the overall run deadline
// or a control action — so the caller records cancellation/timeout instead of
// a completed run. A server-side wait that expires reports timedOut while tasks
// are still running; the parent renews it rather than treating the timeout as
// completion.
func waitForChildBackgroundTasks(sessionID string, done <-chan struct{}) bool {
	return waitForChildBackgroundTasksOn(defaultRuntime.linkSession(), sessionID, done)
}

func (rt *subagentRuntime) waitForChildBackgroundTasks(sessionID string, done <-chan struct{}) bool {
	return waitForChildBackgroundTasksOn(rt.linkSession(), sessionID, done)
}

func waitForChildBackgroundTasksOn(sess *link.Session, sessionID string, done <-chan struct{}) bool {
	if sessionID == "" {
		return true
	}
	cancelChild := func() {
		if sess != nil {
			sess.CancelChild(sessionID)
		} else {
			link.CancelChild(sessionID)
		}
	}
	sendWait := func() (any, error) {
		if sess != nil {
			return sess.SendToChildWithTimeout(sessionID, map[string]any{"op": "bg-tasks-wait"}, childTasksWait+childTasksTransportLimit)
		}
		return link.SendToChildWithTimeout(sessionID, map[string]any{"op": "bg-tasks-wait"}, childTasksWait+childTasksTransportLimit)
	}
	for {
		select {
		case <-done:
			cancelChild()
			return false
		default:
		}
		answered := make(chan childWaitReply, 1)
		go func() {
			data, err := sendWait()
			answered <- childWaitReply{data: data, err: err}
		}()
		select {
		case <-done:
			cancelChild()
			return false
		case reply := <-answered:
			if reply.err != nil {
				return true
			}
			if status, ok := reply.data.(map[string]any); ok {
				if timedOut, _ := status["timedOut"].(bool); timedOut {
					continue
				}
			}
			return true
		}
	}
}

// childWaitReply is one wait operation's result: the child's data payload and
// transport error. The channel carrying it is buffered (size 1) so the sender
// never blocks when done closes and the waiting caller has already returned.
type childWaitReply struct {
	data any
	err  error
}
