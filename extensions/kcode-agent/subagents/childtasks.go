package pi_subagents

// A child's background tasks, observed through the Package's link. The
// parent's completion gate is one long-lived operation: the child subscribes
// to its shell's status events and waits for an agent turn to settle with no
// background tasks running. There is no status polling loop. Both ends retain
// deadlines, and cancelling the run closes the operation connection to wake the
// wait.

import (
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

const (
	bgStatusChannel          = "kcode-shell:status"
	bgStatusRequest          = "kcode-shell:status.request"
	childTasksTransportLimit = 3 * time.Second
)

// childTasksWait bounds the event-driven completion gate. The operation's
// network deadline includes a small amount of transport headroom.
var childTasksWait = 10 * time.Minute

var (
	bgStatusMu            sync.Mutex
	bgStatusOff           func()
	bgStatusDisconnectOff func()
	bgStatusRunning       = -1 // -1 means subscribed but no shell status has arrived
	bgStatusActive        bool
	bgStatusChanged       = make(chan struct{})
	bgAgentActive         bool
	bgSettledClean        bool
	bgSettledUnknown      bool
)

// Agent lifecycle events: a gate releases only after an agent_settled event
// observed with zero running tasks (or after an unknown settle is answered by
// a zero snapshot while the session stays idle). A task draining while the
// session is already idle does not open the gate: its notification is about to
// start a new turn, which must settle before the parent can be told the child
// completed.
func init() {
	extensionHooks = append(extensionHooks, func(e *sdk.Extension) {
		e.OnEvent(sdk.EventAgentStart, func(sdk.Context, map[string]any) (any, error) {
			noteAgentStart()
			return nil, nil
		})
		e.OnEvent(sdk.EventAgentSettled, func(sdk.Context, map[string]any) (any, error) {
			noteAgentSettled()
			return nil, nil
		})
	})
}

func noteAgentStart() {
	bgStatusMu.Lock()
	bgAgentActive = true
	bgSettledClean, bgSettledUnknown = false, false
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

func noteAgentSettled() {
	bgStatusMu.Lock()
	bgAgentActive = false
	switch {
	case bgStatusActive && bgStatusRunning == 0:
		bgSettledClean, bgSettledUnknown = true, false
	case bgStatusActive && bgStatusRunning < 0:
		bgSettledClean, bgSettledUnknown = false, true
	default:
		bgSettledClean, bgSettledUnknown = false, false
	}
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

func noteBackgroundStatus(running int) {
	bgStatusMu.Lock()
	bgStatusRunning = running
	bgStatusActive = true
	if running != 0 {
		bgSettledClean, bgSettledUnknown = false, false
	} else if !bgAgentActive && bgSettledUnknown {
		bgSettledClean, bgSettledUnknown = true, false
	}
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

// signalBackgroundStatusLocked broadcasts one status transition by closing
// the current generation's channel. Waiters never need to wake periodically.
func signalBackgroundStatusLocked() {
	close(bgStatusChanged)
	bgStatusChanged = make(chan struct{})
}

func bindBackgroundStatus() {
	bgStatusMu.Lock()
	prev, prevDisconnect := bgStatusOff, bgStatusDisconnectOff
	bgStatusOff, bgStatusDisconnectOff = nil, nil
	bgStatusRunning = -1
	bgStatusActive = true
	bgAgentActive, bgSettledClean, bgSettledUnknown = false, false, false
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
	if prev != nil {
		prev()
	}
	if prevDisconnect != nil {
		prevDisconnect()
	}
	off := link.On(bgStatusChannel, func(data any) {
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
		noteBackgroundStatus(int(running))
	})
	disconnect := link.On(link.ShellDisconnectedChannel, func(any) {
		markBackgroundDisconnected()
	})
	bgStatusMu.Lock()
	bgStatusOff, bgStatusDisconnectOff = off, disconnect
	bgStatusMu.Unlock()
	// Subscribe first, then make one snapshot request. Later updates are
	// pushed by kcode-shell as task state changes.
	_ = link.Emit(bgStatusRequest, map[string]any{})
}

func markBackgroundDisconnected() {
	bgStatusMu.Lock()
	bgStatusRunning = -1
	bgStatusActive = false
	bgSettledClean, bgSettledUnknown = false, false
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

func releaseBackgroundStatus() {
	bgStatusMu.Lock()
	off, disconnect := bgStatusOff, bgStatusDisconnectOff
	bgStatusOff, bgStatusDisconnectOff = nil, nil
	bgStatusRunning = 0
	bgStatusActive = false
	bgAgentActive, bgSettledClean, bgSettledUnknown = false, false, false
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
	if off != nil {
		off()
	}
	if disconnect != nil {
		disconnect()
	}
}

// backgroundTaskCount returns -1 while the shell's first status is still
// unknown. Unknown is deliberately not zero: a fast child must not turn a
// missing status into permission to report completion.
func backgroundTaskCount() int {
	bgStatusMu.Lock()
	defer bgStatusMu.Unlock()
	return bgStatusRunning
}

// waitForBackgroundTasks serves the child's side of the completion gate. It
// requests one fresh snapshot, then sleeps until the session has settled with
// no tasks running, the shell disconnects, or the timeout expires.
func waitForBackgroundTasks(timeout time.Duration) map[string]any {
	_ = link.Emit(bgStatusRequest, map[string]any{})
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		bgStatusMu.Lock()
		running, active, clean, changed := bgStatusRunning, bgStatusActive, bgSettledClean, bgStatusChanged
		bgStatusMu.Unlock()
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

// waitForChildBackgroundTasks sends wait operations and returns true only when
// the child reports the gate satisfied (or is unreachable, already unable to
// report work; RPC shutdown then terminates the child and its job tree). It
// returns false when the run's done channel closes — the overall run deadline
// or a control action — so the caller records cancellation/timeout instead of
// a completed run. A server-side wait that expires reports timedOut while tasks
// are still running; the parent renews it rather than treating the timeout as
// completion.
func waitForChildBackgroundTasks(sessionID string, done <-chan struct{}) bool {
	if sessionID == "" {
		return true
	}
	for {
		select {
		case <-done:
			link.CancelChild(sessionID)
			return false
		default:
		}
		answered := make(chan childWaitReply, 1)
		go func() {
			data, err := link.SendToChildWithTimeout(sessionID, map[string]any{"op": "bg-tasks-wait"}, childTasksWait+childTasksTransportLimit)
			answered <- childWaitReply{data: data, err: err}
		}()
		select {
		case <-done:
			link.CancelChild(sessionID)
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
