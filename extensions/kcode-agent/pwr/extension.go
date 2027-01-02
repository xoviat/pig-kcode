// Package pwr keeps the machine awake while a Pig run is active — an
// agent turn, a kcode-shell task, or a detached async subagent worker — so
// an automatic idle suspend cannot interrupt work that is still going.
//
// The lifecycle contract:
//
//	session_start     arm the mechanism, warn once when this OS has no
//	                  backend, subscribe to kcode-shell's status bus, and
//	                  install a fresh activity-lease coordinator for the
//	                  session generation (replacing any prior generation)
//	agent_start       acquire the run lease for the current generation
//	agent_settled     close that run lease (runs settle on abort and error too)
//	status busy=true  acquire the task lease; busy=false, watcher stop, or a
//	                  shell disconnect closes it
//	worker start/end  the parent session owns a worker lease for every
//	                  detached async subagent until its completion is handed
//	                  to a parent agent turn; the child's own pwr
//	                  session_shutdown is never the only hold
//	session_shutdown  stop the subscription, close the generation's
//	                  coordinator (every lease invalidated and the hold
//	                  released immediately), join the owner goroutine
//
// All activities acquire and close the same generic lease through one
// coordinator per session generation. The coordinator combines live leases
// into the engine's one hold, computes the display flag as the OR of live
// leases, keeps the status line in step with the hold, and owns the grace
// window. The last lease down releases after a 30-second grace
// (awake.releaseGrace): a task's completion closes the task lease and queues
// the resume that acquires the run lease milliseconds later, and releasing
// instantly can let the OS commit to an idle sleep inside that gap —
// suspending the resume's in-flight request. A lease acquired inside the
// window cancels the release; session replacement and session_shutdown close
// the old generation immediately, invalidating every old lease so a stale
// close cannot release or retain a new session's hold.
//
// Handlers only record intent and return; the platform work happens on one
// long-lived goroutine owned by the engine, and every failure is logged and
// swallowed so pig-pwr can never break the run it watches. Lease acquisition
// is reference-independent: closing one lease never releases another.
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

// ActivityKind names the class of activity a lease holds awake. Kinds are
// diagnostic; every activity uses the same lease lifecycle and coordinator.
type ActivityKind string

const (
	ActivityRun     ActivityKind = "run"
	ActivityTasks   ActivityKind = "tasks"
	ActivityWorkers ActivityKind = "workers"
)

// Lease is one hold on the current session's activity coordinator. Close is
// idempotent and safe from any goroutine; a lease from a replaced or
// shut-down generation closes as a no-op.
type Lease interface {
	Close()
}

// ActivityController is the per-extension-instance boundary the composed
// root passes to other extensions (including subagents). Acquire requests
// one lease of kind owned by owner; display asks for the display keep-awake
// when the session's pig-pwr display setting is enabled.
type ActivityController interface {
	Acquire(kind ActivityKind, owner string, display bool) Lease
}

// Controller is the per-extension-instance activity controller. It points at
// only the current session generation's coordinator; acquisitions and
// replacement are serialized by mu so an old generation's cleanup can never
// release a lease acquired in the new one.
type Controller struct {
	mu             sync.Mutex
	engine         *awake.Engine
	sess           *activitySession
	nextGeneration uint64
}

// activitySession is one session generation's coordinator and the leases pwr
// itself retains for its own sources (run and shell tasks). All fields except
// coord are guarded by Controller.mu.
type activitySession struct {
	ctrl       *Controller
	generation uint64
	coord      *awake.Coordinator
	settings   func() awake.Settings
	runLease   Lease
	taskLease  Lease
}

type noopLease struct{}

func (noopLease) Close() {}

func newController(engine *awake.Engine) *Controller {
	return &Controller{engine: engine}
}

// Acquire adds one lease of kind for owner to the current session's
// coordinator. It returns a no-op lease when pwr is disabled, no session has
// started, or the session has shut down or been replaced.
func (c *Controller) Acquire(kind ActivityKind, owner string, display bool) Lease {
	if c == nil {
		return noopLease{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.sess
	if s == nil {
		return noopLease{}
	}
	lease, ok := s.acquireLocked(awake.ActivityKind(kind), owner, display)
	if !ok {
		return noopLease{}
	}
	return lease
}

// Held reports whether the current session generation is holding the machine
// awake (including during its release grace).
func (c *Controller) Held() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	s := c.sess
	if s == nil {
		c.mu.Unlock()
		return false
	}
	defer c.mu.Unlock()
	return s.coord.Held()
}

// Counts returns the current session generation's live lease counts by kind.
func (c *Controller) Counts() map[ActivityKind]int {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess == nil {
		return nil
	}
	raw := c.sess.coord.Counts()
	out := make(map[ActivityKind]int, len(raw))
	for kind, n := range raw {
		out[ActivityKind(kind)] = n
	}
	return out
}

// acquireLocked acquires one lease in s. It applies the session's enabled
// and display settings; the display request is honoured only while the
// session's pig-pwr.display setting is on. The bool is false when pwr is
// disabled or the coordinator is already closed. Callers hold Controller.mu.
func (s *activitySession) acquireLocked(kind awake.ActivityKind, owner string, display bool) (Lease, bool) {
	if s == nil || s.coord == nil {
		return noopLease{}, false
	}
	settings := s.settings()
	if !settings.Enabled {
		return noopLease{}, false
	}
	lease := s.coord.Acquire(kind, owner, display && settings.Display)
	if lease == nil {
		return noopLease{}, false
	}
	return lease, true
}

// replaceSession installs a fresh coordinator for a session_start, replacing
// the prior generation. The order is deliberate: detach the old coordinator
// so no acquisition can enter it, close it (invalidating every old lease and
// releasing the shared engine hold immediately), construct the new
// coordinator, then publish it. A stale lease close from the old generation
// becomes a no-op against the old coordinator, and no old cleanup can touch
// the new coordinator.
func (c *Controller) replaceSession(settings func() awake.Settings, onChange func(bool)) *activitySession {
	if c == nil {
		return nil
	}
	if settings == nil {
		settings = func() awake.Settings { return awake.DefaultSettings() }
	}
	c.mu.Lock()
	old := c.sess
	c.sess = nil
	if old != nil {
		if old.coord != nil {
			old.coord.Close()
		}
		old.runLease = nil
		old.taskLease = nil
	}
	c.nextGeneration++
	coord := awake.NewCoordinator(c.engine, c.nextGeneration, onChange)
	s := &activitySession{ctrl: c, generation: c.nextGeneration, coord: coord, settings: settings}
	c.sess = s
	c.mu.Unlock()
	return s
}

// clearSession detaches and closes the current generation for session
// shutdown. Every live lease is invalidated and the engine hold is released
// immediately, with no grace.
func (c *Controller) clearSession() {
	if c == nil {
		return
	}
	c.mu.Lock()
	old := c.sess
	c.sess = nil
	if old != nil {
		if old.coord != nil {
			old.coord.Close()
		}
		old.runLease = nil
		old.taskLease = nil
	}
	c.mu.Unlock()
}

// agentStart retains one run lease for the current generation. A repeated
// agent_start while the lease is held is a no-op, so starts never leak
// duplicate leases.
func (c *Controller) agentStart() {
	if c == nil {
		return
	}
	c.mu.Lock()
	s := c.sess
	if s == nil || s.runLease != nil {
		c.mu.Unlock()
		return
	}
	lease, ok := s.acquireLocked(awake.ActivityRun, "agent", true)
	if ok {
		s.runLease = lease
	}
	c.mu.Unlock()
}

// agentSettled closes the current generation's run lease, if any. Closing
// happens outside the controller lock so a concurrent replacement cannot be
// blocked by a lease close, and an old lease's close is a no-op after
// replacement.
func (c *Controller) agentSettled() {
	if c == nil {
		return
	}
	c.mu.Lock()
	s := c.sess
	var lease Lease
	if s != nil && s.runLease != nil {
		lease = s.runLease
		s.runLease = nil
	}
	c.mu.Unlock()
	if lease != nil {
		lease.Close()
	}
}

// setTasks records one kcode-shell busy state on this session generation's
// task lease. busy=true retains one lease (repeats are no-ops); busy=false or
// watcher stop closes it. A watcher from a replaced generation targets its
// old session and becomes a no-op once that generation is detached.
func (s *activitySession) setTasks(busy bool) {
	if s == nil || s.ctrl == nil {
		return
	}
	c := s.ctrl
	c.mu.Lock()
	if c.sess != s {
		c.mu.Unlock()
		return
	}
	if busy {
		if s.taskLease == nil {
			if lease, ok := s.acquireLocked(awake.ActivityTasks, "kcode-shell", true); ok {
				s.taskLease = lease
			}
		}
		c.mu.Unlock()
		return
	}
	lease := s.taskLease
	s.taskLease = nil
	c.mu.Unlock()
	if lease != nil {
		lease.Close()
	}
}

// sessionHost is the slice of the host/session pwr's lifecycle needs. The
// production handlers adapt sdk.Context; tests supply fakes so the real
// controller and coordinator run without OS calls or a live link.
type sessionHost struct {
	settings  func() awake.Settings
	onHeld    func(held bool)
	notify    func(message, level string)
	sessionID func() string
}

func hostFromContext(ctx sdk.Context) sessionHost {
	return sessionHost{
		settings: func() awake.Settings { return readSettings(ctx) },
		onHeld: func(held bool) {
			if held {
				ctx.SetStatus(statusKey, statusIcon)
			} else {
				ctx.ClearStatus(statusKey)
			}
		},
		notify: func(message, level string) { ctx.Notify(message, level) },
		sessionID: func() string {
			if sid, err := ctx.SessionManager().GetSessionID(); err == nil {
				return sid
			}
			return ""
		},
	}
}

func (h sessionHost) withDefaults() sessionHost {
	if h.settings == nil {
		h.settings = func() awake.Settings { return awake.DefaultSettings() }
	}
	if h.onHeld == nil {
		h.onHeld = func(bool) {}
	}
	if h.notify == nil {
		h.notify = func(string, string) {}
	}
	return h
}

// runtime owns one extension instance's engine, controller, task watcher and
// link endpoint.
type runtime struct {
	engine     *awake.Engine
	controller *Controller

	watcher  atomic.Pointer[taskWatch]
	linkMu   sync.Mutex
	linkSess *link.Session
}

func newRuntime(engine *awake.Engine) *runtime {
	return &runtime{engine: engine, controller: newController(engine)}
}

// startSession handles session_start (including in-place replacement).
func (r *runtime) startSession(host sessionHost) {
	host = host.withDefaults()
	oldWatch := r.watcher.Swap(nil)
	// Install the new generation before any other session initialization:
	// the controller locks, detaches the old coordinator, closes it and its
	// engine hold, constructs the new coordinator, then publishes it.
	session := r.controller.replaceSession(host.settings, host.onHeld)
	if oldWatch != nil {
		oldWatch.Stop()
	}
	var sess *link.Session
	if host.sessionID != nil {
		if id := host.sessionID(); id != "" {
			if s, err := link.StartSession(id); err == nil {
				sess = s
			}
		}
	}
	r.linkMu.Lock()
	old := r.linkSess
	r.linkSess = sess
	r.linkMu.Unlock()
	if old != nil {
		old.Stop()
	}
	settings := host.settings()
	if !settings.Enabled {
		return
	}
	if err := r.engine.Start(); err != nil {
		// Fail soft: warn once, stay a no-op, keep the run healthy.
		host.notify("pig-pwr: "+err.Error()+" — staying idle-safe (no keep-awake here)", "warn")
		return
	}
	diag.Logf("armed with %s", r.engine.Platform())
	// The kcode-shell busy-watch. Detecting the plugin is the subscription
	// itself: no status ever arrives (plugin absent, or too old for the
	// status events) leaves this watch inactive and only the agent-run lease
	// ever holds. Nothing else inspects installs or versions.
	r.watcher.Store(startTaskWatch(session, sess))
}

func (r *runtime) agentStart() {
	r.controller.agentStart()
}

func (r *runtime) agentSettled() {
	r.controller.agentSettled()
}

// stopSession handles session_shutdown: the subscription stops first so it
// cannot acquire a late task lease, then the generation's coordinator is
// closed (every lease invalidated and the hold released immediately), the
// engine stops, and the link releases its reference.
func (r *runtime) stopSession(host sessionHost) {
	host = host.withDefaults()
	if w := r.watcher.Swap(nil); w != nil {
		w.Stop()
	}
	r.controller.clearSession()
	r.engine.Stop()
	r.linkMu.Lock()
	sess := r.linkSess
	r.linkSess = nil
	r.linkMu.Unlock()
	if sess != nil {
		sess.Stop()
	}
}

// Register wires pig-pwr's lifecycle handlers onto ext: the pig-kcode
// package registers all four extensions' factories on one *sdk.Extension,
// and a standalone pig-pwr still registers itself under its own name.
func Register(ext *sdk.Extension) {
	RegisterWithActivityController(ext)
}

// RegisterWithActivityController is Register returning the per-instance
// activity controller the root factory passes to the subagents extension.
// Register keeps its historical signature for standalone callers.
func RegisterWithActivityController(ext *sdk.Extension) *Controller {
	engine := awake.New(func(message string) {
		diag.Logf("%s", message)
	})
	return register(ext, engine)
}

func register(ext *sdk.Extension, engine *awake.Engine) *Controller {
	rt := newRuntime(engine)
	ext.OnSessionStart(func(ctx sdk.Context, _ map[string]any) (any, error) {
		rt.startSession(hostFromContext(ctx))
		return nil, nil
	})
	ext.OnEvent(sdk.EventAgentStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		rt.agentStart()
		return nil, nil
	})
	ext.OnEvent(sdk.EventAgentSettled, func(ctx sdk.Context, _ map[string]any) (any, error) {
		rt.agentSettled()
		return nil, nil
	})
	ext.OnSessionShutdown(func(ctx sdk.Context, _ map[string]any) (any, error) {
		rt.stopSession(hostFromContext(ctx))
		return nil, nil
	})
	return rt.controller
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
