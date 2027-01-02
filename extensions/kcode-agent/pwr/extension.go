// Package pwr keeps the machine awake while a Pig run is active — an
// agent turn, or a background task kcode-shell is still running — so an
// automatic idle suspend cannot interrupt work that is still going.
//
// The lifecycle contract:
//
//	session_start     arm the mechanism, warn once when this OS has no
//	                  backend, and subscribe to kcode-shell' status bus
//	agent_start       add the run as a hold reason
//	agent_settled     drop it (runs settle on abort and error too)
//	status busy=true  add kcode-shell' busy state as a hold reason
//	status busy=false drop it; a shell disconnect drops it too
//	worker start/end  the parent's detached async subagent workers hold the
//	                  parent session awake (ReasonWorkers) until their
//	                  completion notice is queued or sent; the child's own
//	                  pwr session_shutdown must never be the only hold
//	session_shutdown  stop the subscription, clear every reason, join the
//	                  owner goroutine
//
// The last reason down releases after a 30-second grace
// (awake.releaseGrace): a task's completion drops the task reason and
// queues the resume that re-takes the run reason milliseconds later, and
// releasing instantly can let the OS commit to an idle sleep inside that
// gap — suspending the resume's in-flight request. A reason that comes
// back inside the window cancels the release; session_shutdown still
// releases immediately.
//
// Handlers only record intent and return; the platform work happens on one
// long-lived goroutine owned by the engine, and every failure is logged and
// swallowed so pig-pwr can never break the run it watches. The two hold
// reasons are combined before they reach the engine, so releasing one never
// releases the other.
package pwr

import (
	"sync"
	"sync/atomic"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
	"github.com/xoviat/pig-kcode/pwr/internal/awake"
	"github.com/xoviat/pig-kcode/pwr/internal/diag"
)

// statusKey is the footer status line shown while the system is held awake.
const statusKey = "pig-pwr"

// statusIcon is the whole status line while the system is held awake: one
// glyph keeps the footer short.
const statusIcon = "⚡"

// WorkerWake is the per-extension-instance controller a parent session uses
// to hold the current session awake while its detached async subagent workers
// are active. AcquireWorker returns an idempotent release function for one
// worker; the hold is dropped only when the last acquired worker releases.
// After session_shutdown (or a replacement session_start) the controller
// targets the new session, and a stale release is a no-op.
type WorkerWake struct {
	mu   sync.Mutex
	sess *workerWakeSession
}

type workerWakeSession struct {
	reasons  *awake.Reasons
	settings func() awake.Settings
	active   int
}

// AcquireWorker adds one worker hold to the current session and returns its
// idempotent release function. It is a no-op when pwr is disabled, shut down,
// or no session has started yet.
func (w *WorkerWake) AcquireWorker() func() {
	if w == nil {
		return func() {}
	}
	w.mu.Lock()
	s := w.sess
	if s == nil {
		w.mu.Unlock()
		return func() {}
	}
	settings := s.settings()
	if !settings.Enabled {
		w.mu.Unlock()
		return func() {}
	}
	s.active++
	s.reasons.Set(awake.ReasonWorkers, true, settings.Display)
	w.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if w.sess != s {
				return // a shut-down or replaced session owns its own holds
			}
			if s.active > 0 {
				s.active--
			}
			if s.active == 0 {
				s.reasons.Set(awake.ReasonWorkers, false, false)
			}
		})
	}
}

// replaceSession installs next for a session_start, replacing old. A
// replacement session can reuse this extension instance while the previous
// Reasons still holds run, task, or worker reasons on the shared engine:
// detach the controller first, clear the old Reasons so the engine is
// released, and only then make the new session available for acquisitions.
// Clearing old before installing next also keeps a concurrent new acquisition
// from racing the old hold's release.
func (w *WorkerWake) replaceSession(old, next *awake.Reasons, settings func() awake.Settings) {
	if settings == nil {
		settings = func() awake.Settings { return awake.DefaultSettings() }
	}
	w.mu.Lock()
	w.sess = nil // stale releases and acquisitions from old become no-ops
	if old != nil && old != next {
		old.Clear()
	}
	w.sess = &workerWakeSession{reasons: next, settings: settings}
	w.mu.Unlock()
}

func (w *WorkerWake) clearSession() {
	w.mu.Lock()
	w.sess = nil
	w.mu.Unlock()
}

// Register wires pig-pwr's lifecycle handlers onto ext: the pig-kcode
// package registers all four extensions' factories on one *sdk.Extension,
// and a standalone pig-pwr still registers itself under its own name.
func Register(ext *sdk.Extension) {
	RegisterWithWake(ext)
}

// RegisterWithWake is Register returning the per-instance worker-hold
// controller the root factory passes to the subagents extension. Register
// keeps its historical signature for standalone callers.
func RegisterWithWake(ext *sdk.Extension) *WorkerWake {
	engine := awake.New(func(message string) {
		diag.Logf("%s", message)
	})
	wake := &WorkerWake{}

	// The combined hold lives outside the handlers: it is written by the
	// agent events and by the kcode-shell subscription's reader goroutine
	// alike, and it owns the status line both report through.
	var reasons atomic.Pointer[awake.Reasons]
	var watcher atomic.Pointer[taskWatch]
	var linkMu sync.Mutex
	var linkSess *link.Session

	ext.OnSessionStart(func(ctx sdk.Context, _ map[string]any) (any, error) {
		// A replacement session_start can reuse this extension instance: stop
		// the old subscription and release the old Reasons before installing
		// the new session so the shared engine is never stranded by the old
		// instance and a new acquisition cannot race its release.
		if w := watcher.Swap(nil); w != nil {
			w.Stop()
		}
		oldReasons := reasons.Swap(nil)
		var sess *link.Session
		if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
			if s, err := link.StartSession(sid); err == nil {
				sess = s
			}
		}
		linkMu.Lock()
		old := linkSess
		linkSess = sess
		linkMu.Unlock()
		if old != nil {
			old.Stop()
		}
		r := awake.NewReasons(engine, func(held bool) {
			if held {
				ctx.SetStatus(statusKey, statusIcon)
			} else {
				ctx.ClearStatus(statusKey)
			}
		})
		wake.replaceSession(oldReasons, r, func() awake.Settings { return readSettings(ctx) })
		reasons.Store(r)
		settings := readSettings(ctx)
		if !settings.Enabled {
			return nil, nil
		}
		if err := engine.Start(); err != nil {
			// Fail soft: warn once, stay a no-op, keep the run healthy.
			ctx.Notify("pig-pwr: "+err.Error()+" — staying idle-safe (no keep-awake here)", "warn")
			return nil, nil
		}
		diag.Logf("armed with %s", engine.Platform())
		// The kcode-shell busy-watch. Detecting the plugin is the
		// subscription itself: no status ever arrives (plugin absent, or
		// too old for the status events) leaves this watch inactive and
		// the agent-run reason alone. Nothing else inspects installs or
		// versions.
		watcher.Store(startTaskWatch(ext, ctx, reasons.Load(), sess))
		return nil, nil
	})

	ext.OnEvent(sdk.EventAgentStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		settings := readSettings(ctx)
		if !settings.Enabled {
			return nil, nil
		}
		if r := reasons.Load(); r != nil {
			// Unsupported OS already warned at session_start; the engine
			// logs anything else. Either way, never fail the emission.
			r.Set(awake.ReasonRun, true, settings.Display)
		}
		return nil, nil
	})

	ext.OnEvent(sdk.EventAgentSettled, func(ctx sdk.Context, _ map[string]any) (any, error) {
		if r := reasons.Load(); r != nil {
			r.Set(awake.ReasonRun, false, false)
		}
		return nil, nil
	})

	ext.OnSessionShutdown(func(ctx sdk.Context, _ map[string]any) (any, error) {
		// Stop the subscription first: while it is running it may still
		// record a busy state, and a reason recorded after Clear would keep
		// the machine up with nobody left to release it.
		if w := watcher.Swap(nil); w != nil {
			w.Stop()
		}
		// Detach the worker controller first so no late subagent release or
		// acquisition can touch the session being cleared.
		wake.clearSession()
		// Clears every reason and joins the owner goroutine; the process is
		// exiting either way, and a stuck flag would keep the machine up
		// forever after Pig is gone.
		if r := reasons.Swap(nil); r != nil {
			r.Clear()
		}
		engine.Stop()
		linkMu.Lock()
		sess := linkSess
		linkSess = nil
		linkMu.Unlock()
		if sess != nil {
			sess.Stop()
		}
		ctx.ClearStatus(statusKey)
		return nil, nil
	})
	return wake
}

// readSettings reads the pig-pwr keys from the host's effective settings. A
// host that has sent no settings yet gets the defaults: on, no display.
func readSettings(ctx sdk.Context) awake.Settings {
	settings, err := ctx.GetSettings()
	if err != nil {
		return awake.DefaultSettings()
	}
	return awake.ParseSettings(settings)
}
