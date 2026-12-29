package pi_subagents

// A child's background tasks, from the parent's side: the session's status snapshot over kcode-shell's status bus,
// the `bg-tasks` answer the child gives over the parent link, and the wait that gates the completion notification —
// the parent only tells the model a subagent is done once the child has settled AND its background tasks are all
// completed (rpc.go waits this out before the child is stopped).
//
// The snapshot runs in every session this extension loads in, parent and child alike: kcode-shell publishes this
// session's task status on `kcode-shell:status` (busy flips, the initial status, answers to a request), and a child
// answers the parent's `bg-tasks` query from its own. The bus is fire-and-forget, so binding subscribes first and
// then asks for the current status — whichever session_start runs first, one answer lands.

import (
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

const (
	// bgStatusChannel is where kcode-shell publishes this session's task status.
	bgStatusChannel = "kcode-shell:status"
	// bgStatusRequest asks kcode-shell for the current status; it answers on bgStatusChannel.
	bgStatusRequest = "kcode-shell:status.request"
)

// The poll cadence and the bound on the wait. The child's own system prompt tells it to kill its background tasks
// before it completes (run.go's childCompletionContract), so the wait is normally over on the first query; the cap
// keeps a task nobody ever kills from holding the parent's notification forever.
var (
	childTasksPoll = time.Second
	childTasksWait = 10 * time.Minute
)

var (
	bgStatusMu      sync.Mutex
	bgStatusOff     func() // this session's subscription, released at shutdown
	bgStatusRunning = -1   // this session's running task count; -1: nothing heard yet
)

// bindBackgroundStatus subscribes this session to kcode-shell's status and asks for the current one, releasing a
// previous subscription first (session_start can run again in one process without a shutdown between, and two
// listeners would deliver every flip twice). A bus the host refuses leaves the snapshot unset rather than failing
// the session — a session whose status can never be heard reports no tasks, which is the truth for a session
// without kcode-shell.
func bindBackgroundStatus(ctx sdk.Context) {
	bgStatusMu.Lock()
	prev := bgStatusOff
	bgStatusOff = nil
	bgStatusMu.Unlock()
	if prev != nil {
		prev()
	}
	off, err := ctx.Events().On(bgStatusChannel, func(_ sdk.Context, data any) error {
		m, ok := data.(map[string]any)
		if !ok {
			return nil
		}
		if ev, _ := m["event"].(string); ev != "status" {
			return nil
		}
		running, ok := m["running"].(float64)
		if !ok {
			return nil
		}
		bgStatusMu.Lock()
		bgStatusRunning = int(running)
		bgStatusMu.Unlock()
		return nil
	})
	if err == nil {
		bgStatusMu.Lock()
		bgStatusOff = off
		bgStatusMu.Unlock()
	}
	// Ask for the current status: the subscription must be in place before the request, so the answer cannot be
	// missed — the same subscribe-then-ask the pig-pwr hold uses.
	_ = ctx.Events().Emit(bgStatusRequest, map[string]any{})
}

// releaseBackgroundStatus unsubscribes the session's listener and forgets its snapshot.
func releaseBackgroundStatus() {
	bgStatusMu.Lock()
	off := bgStatusOff
	bgStatusOff = nil
	bgStatusRunning = -1
	bgStatusMu.Unlock()
	if off != nil {
		off()
	}
}

// backgroundTaskCount is this session's running background-task count: 0 when nothing was ever heard — a session
// without kcode-shell has no background tasks, and a status that has not arrived yet has none running either (the
// seed request fills it in long before any query can arrive).
func backgroundTaskCount() int {
	bgStatusMu.Lock()
	defer bgStatusMu.Unlock()
	if bgStatusRunning < 0 {
		return 0
	}
	return bgStatusRunning
}

// childTaskCount reads the running count out of a `bg-tasks` reply: anything that does not name one counts as no
// tasks, so a reply the parent cannot parse never holds the notification.
func childTaskCount(data any) int {
	m, ok := data.(map[string]any)
	if !ok {
		return 0
	}
	switch v := m["running"].(type) {
	case float64: // encoding/json's number
		return int(v)
	case int: // a hand-written reply (the link's own tests)
		return v
	default: // missing, null, or some other shape
		return 0
	}
}

// waitForChildBackgroundTasks holds the caller until the named child reports no running background tasks. It returns
// at once when the child cannot be reached (it is gone — a dead child's tasks died with it and are not its to
// finish), when done closes (the run was stopped), or when the cap passes; a session that never pinned a child has
// nothing to query.
func waitForChildBackgroundTasks(sessionID string, done <-chan struct{}) {
	if sessionID == "" {
		return
	}
	deadline := time.Now().Add(childTasksWait)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			return
		default:
		}
		data, err := sendToChild(sessionID, map[string]any{"op": "bg-tasks"})
		if err != nil {
			return // no link to that child: it is gone, or never registered — nothing left to wait for
		}
		if childTaskCount(data) == 0 {
			return
		}
		select {
		case <-time.After(childTasksPoll):
		case <-done:
			return
		}
	}
}
