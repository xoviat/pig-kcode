package pwr

import (
	"errors"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
	"github.com/xoviat/pig-kcode/pwr/internal/awake"
	"github.com/xoviat/pig-kcode/pwr/internal/bgtasks"
	"github.com/xoviat/pig-kcode/pwr/internal/diag"
)

// taskWatch is one kcode-shell busy subscription. It owns the reader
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

// bus adapts this session's link (link/) to the interface internal/bgtasks
// subscribes through, so that package and its tests never import the SDK.
//
// Both calls are in-process: On registers a local handler for the events
// kcode-shell pushes over the persistent connection, Emit pushes one back
// over it. There is no host RPC and no request lifetime anywhere on this
// path, so the subscription's own goroutine may call them freely.
type bus struct{ sess *link.Session }

func (b bus) On(channel string, handler func(any)) (func(), error) {
	if b.sess == nil {
		return nil, errors.New("the session link is not listening")
	}
	return b.sess.On(channel, handler), nil
}

func (b bus) Emit(channel string, data any) error {
	if b.sess == nil {
		return errors.New("the session link is not listening")
	}
	return b.sess.Emit(channel, data)
}

// startTaskWatch subscribes to this session's kcode-shell status and
// holds the machine awake while the plugin reports busy tasks.
//
// The subscription IS the detection: a session without the plugin hears no
// status, and a plugin too old for the status bus never answers the
// request. Either way Subscribe fails, this watch goes inactive, and only
// the agent-run reason ever holds — pig-pwr never inspects installs or
// versions to decide that.
func startTaskWatch(ext *sdk.Extension, ctx sdk.Context, reasons *awake.Reasons, sess *link.Session) *taskWatch {
	w := &taskWatch{
		state:  "connecting",
		done:   make(chan struct{}),
		stopCh: make(chan struct{}),
	}
	go w.run(ext, ctx, reasons, sess)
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

func (w *taskWatch) run(ext *sdk.Extension, ctx sdk.Context, reasons *awake.Reasons, sess *link.Session) {
	defer close(w.done)

	watch, err := bgtasks.Subscribe(bus{sess: sess}, bgtasks.Options{
		Stop: w.stopCh,
		Logf: diag.Logf,
	})
	if err != nil {
		if errors.Is(err, bgtasks.ErrStopped) {
			w.setState("stopped")
			return
		}
		// Expected whenever kcode-shell is absent or too old: one line of
		// context, and background-task holds simply stay off.
		w.setState("inactive")
		diag.Logf("kcode-shell busy-watch inactive: %v", err)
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
	diag.Logf("kcode-shell busy-watch watching (busy=%v)", watch.Busy)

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
	diag.Logf("kcode-shell busy-watch stopped")
}

// setTasks records one kcode-shell busy state as a hold reason, reading
// the display setting fresh so a mid-session change is honoured the same
// way agent_start honours it.
func setTasks(ctx sdk.Context, reasons *awake.Reasons, busy bool) {
	if reasons == nil {
		return
	}
	reasons.Set(awake.ReasonTasks, busy, readSettings(ctx).Display)
}
