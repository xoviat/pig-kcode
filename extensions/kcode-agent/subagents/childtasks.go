package pi_subagents

// A child's background tasks, observed through the Package's link. The
// parent's completion gate is one long-lived operation: the child subscribes
// to its shell's status events and replies when the running count reaches
// zero. There is no status polling loop. Both ends retain deadlines, and
// cancelling the run closes the operation connection to wake the wait.

import (
	"sync"
	"time"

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
)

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
		bgStatusMu.Lock()
		bgStatusRunning = int(running)
		bgStatusActive = true
		signalBackgroundStatusLocked()
		bgStatusMu.Unlock()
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
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

func releaseBackgroundStatus() {
	bgStatusMu.Lock()
	off, disconnect := bgStatusOff, bgStatusDisconnectOff
	bgStatusOff, bgStatusDisconnectOff = nil, nil
	bgStatusRunning = 0
	bgStatusActive = false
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
// requests one fresh snapshot, then sleeps on status events until no tasks
// remain, the session shuts down, or the timeout expires.
func waitForBackgroundTasks(timeout time.Duration) map[string]any {
	_ = link.Emit(bgStatusRequest, map[string]any{})
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		bgStatusMu.Lock()
		running, active, changed := bgStatusRunning, bgStatusActive, bgStatusChanged
		bgStatusMu.Unlock()
		if !active || running == 0 {
			return map[string]any{"running": max(running, 0), "known": running >= 0}
		}
		select {
		case <-changed:
		case <-timer.C:
			return map[string]any{"running": max(running, 0), "known": running >= 0, "timedOut": true}
		}
	}
}

// waitForChildBackgroundTasks sends one wait operation and returns on its
// reply, cancellation, or deadline. An unreachable child is already unable
// to report work; RPC shutdown then terminates the child and its job tree.
func waitForChildBackgroundTasks(sessionID string, done <-chan struct{}) {
	if sessionID == "" {
		return
	}
	answered := make(chan error, 1)
	go func() {
		_, err := link.SendToChildWithTimeout(sessionID, map[string]any{"op": "bg-tasks-wait"}, childTasksWait+childTasksTransportLimit)
		answered <- err
	}()
	select {
	case <-answered:
	case <-done:
		link.CancelChild(sessionID)
	}
}
