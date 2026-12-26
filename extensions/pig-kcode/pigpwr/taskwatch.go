package pig_pwr

import (
	"errors"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/pigpwr/internal/awake"
	"github.com/xoviat/pig-kcode/pigpwr/internal/bgtasks"
	"github.com/xoviat/pig-kcode/pigpwr/internal/diag"
)

// taskWatch is one pig-bg-tasks busy subscription. It owns the reader
// goroutine: session_start starts it, session_shutdown stops it and waits
// (briefly) for the reader to let go, so no hold for background tasks can
// outlive the session.
type taskWatch struct {
	mu     sync.Mutex
	state  string // "connecting" → "watching" → "inactive" / "stopped"
	live   *bgtasks.Watch
	done   chan struct{}
	stopCh chan struct{}
	once   sync.Once
}

// bus adapts this session's event bus to the interface internal/bgtasks
// subscribes through, so that package and its tests never import the SDK.
//
// Every call it makes comes from the subscription's own goroutine, never
// from inside a handler, so they ride the extension's connection
// ([sdk.Extension.Events]) rather than the session_start request's
// ([sdk.Context.Events]): a request-bound call is ordered and cancelled
// with that request, and session_start has long returned by the time the
// reader asks for a status.
type bus struct{ ext *sdk.Extension }

func (b bus) On(channel string, handler func(any)) (func(), error) {
	return b.ext.Events().On(channel, func(_ sdk.Context, data any) error {
		// The listener must not fail the emitter: a payload this
		// subscription cannot read is skipped inside, and the error of a
		// bus handler is reported as this extension's error.
		handler(data)
		return nil
	})
}

func (b bus) Emit(channel string, data any) error {
	return b.ext.Events().Emit(channel, data)
}

// startTaskWatch subscribes to this session's pig-bg-tasks status and
// holds the machine awake while the plugin reports busy tasks.
//
// The subscription IS the detection: a session without the plugin hears no
// status, and a plugin too old for the status bus never answers the
// request. Either way Subscribe fails, this watch goes inactive, and only
// the agent-run reason ever holds — pig-pwr never inspects installs or
// versions to decide that.
func startTaskWatch(ext *sdk.Extension, ctx sdk.Context, reasons *awake.Reasons) *taskWatch {
	w := &taskWatch{
		state:  "connecting",
		done:   make(chan struct{}),
		stopCh: make(chan struct{}),
	}
	go w.run(ext, ctx, reasons)
	return w
}

func (w *taskWatch) setState(state string) {
	w.mu.Lock()
	w.state = state
	w.mu.Unlock()
}

func (w *taskWatch) setLive(live *bgtasks.Watch) {
	w.mu.Lock()
	w.live = live
	w.mu.Unlock()
}

// State is the subscription's current state, for diagnostics.
func (w *taskWatch) State() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.state
}

// Stop ends the subscription and waits for the reader goroutine to leave,
// bounded so a wedged host call can never hang session_shutdown. Safe to
// call more than once and from any goroutine.
func (w *taskWatch) Stop() {
	w.once.Do(func() {
		close(w.stopCh)
		w.mu.Lock()
		live := w.live
		w.mu.Unlock()
		if live != nil {
			_ = live.Close() // unsubscribes and lets the reader leave
		}
		select {
		case <-w.done:
		case <-time.After(2 * time.Second):
			diag.Logf("task watch did not stop within 2s; the engine stop still releases the hold")
		}
	})
}

func (w *taskWatch) run(ext *sdk.Extension, ctx sdk.Context, reasons *awake.Reasons) {
	defer close(w.done)

	watch, err := bgtasks.Subscribe(bus{ext}, bgtasks.Options{
		Stop: w.stopCh,
		Logf: diag.Logf,
	})
	if err != nil {
		if errors.Is(err, bgtasks.ErrStopped) {
			w.setState("stopped")
			return
		}
		// Expected whenever pig-bg-tasks is absent or too old: one line of
		// context, and background-task holds simply stay off.
		w.setState("inactive")
		diag.Logf("pig-bg-tasks busy-watch inactive: %v", err)
		return
	}
	w.setLive(watch)
	select {
	case <-w.stopCh:
		// Stop raced the handshake; it is waiting on done right now.
		_ = watch.Close()
		w.setState("stopped")
		return
	default:
	}
	w.setState("watching")
	diag.Logf("pig-bg-tasks busy-watch watching (busy=%v)", watch.Busy)

	// The handshake's status is a snapshot: a task already running counts
	// from now.
	setTasks(ctx, reasons, watch.Busy)
	for {
		busy, ok := watch.Next()
		if !ok {
			break
		}
		setTasks(ctx, reasons, busy)
	}
	// The subscription is over (session end, reload): nobody can retract a
	// busy state anymore, so stop holding on it.
	setTasks(ctx, reasons, false)
	w.setState("stopped")
	diag.Logf("pig-bg-tasks busy-watch stopped")
}

// setTasks records one pig-bg-tasks busy state as a hold reason, reading
// the display setting fresh so a mid-session change is honoured the same
// way agent_start honours it.
func setTasks(ctx sdk.Context, reasons *awake.Reasons, busy bool) {
	if reasons == nil {
		return
	}
	reasons.Set(awake.ReasonTasks, busy, readSettings(ctx).Display)
}
