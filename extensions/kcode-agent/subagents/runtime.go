package pi_subagents

// Session-instance-local runtime state. An extension instance owns one subagentRuntime:
// its fleet, completion notifier, child session directory, provenance identity and
// background-task gate. PiG gh-839 may run several logical sessions' extension instances
// in one cell process, so none of this may be package-global. The defaultRuntime below
// exists only for package-level unit tests and the legacy RPC compatibility path.

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
	"github.com/xoviat/pig-kcode/provenance"
)

type subagentRuntime struct {
	fleet       *fleetState
	completions *completionNotifier
	bg          *backgroundGate
	activities  ActivityController

	mu                sync.Mutex
	childRunner       func(done <-chan struct{}, req childRequest) (childResult, error) // per-instance test seam; nil uses legacy/SDK
	handoffs          map[*runRecord]*completionHandoff
	parentActive      bool
	handoffFallback   time.Duration
	scheduleHandoff   handoffScheduler
	childSessionDir   string
	sessionID         string
	delegatedParentID string
	depth             int
	hasDepth          bool
	role              string
	runID             string
	hostCtx           sdk.Context
	hostCtxSet        bool
	generation        uint64
	linkSess          *link.Session
	linkOpOff         func()
	// sessionCtx is cancelled at session_shutdown: every detached child prompt and
	// SessionManager/AgentSession cleanup is owned by it.
	sessionCtx    context.Context
	sessionCancel context.CancelFunc

	childrenMu sync.Mutex
	children   map[*childHandle]struct{}

	// slots bounds this session instance's concurrently running children.
	slots chan struct{}

	// Inspector state belongs to this extension instance/logical session:
	// the fleet overlay open flag, and the temp transcript snapshots opened
	// by the inspect plugin (closed and removed by this runtime's shutdown).
	inspectorOpen atomic.Bool
	inspectMu     sync.Mutex
	inspectHeld   map[string]*os.File
}

// runtimeRegistry tracks runtimes only so package test helpers can wait for detached
// runs across extension instances; it never carries session behaviour.
var runtimeRegistry sync.Map

func newSubagentRuntime() *subagentRuntime {
	rt := &subagentRuntime{
		bg:              newBackgroundGate(),
		children:        map[*childHandle]struct{}{},
		handoffs:        map[*runRecord]*completionHandoff{},
		handoffFallback: handoffReleaseFallback,
		scheduleHandoff: realHandoffTimer,
		slots:           make(chan struct{}, maxChildren),
	}
	rt.completions = &completionNotifier{rt: rt}
	rt.fleet = newFleetState()
	rt.fleet.rt = rt
	rt.sessionCtx, rt.sessionCancel = context.WithCancel(context.Background())
	return rt
}

func anyRuntimeActive() bool {
	active := false
	runtimeRegistry.Range(func(key, _ any) bool {
		if rt, ok := key.(*subagentRuntime); ok && rt.fleet != nil && len(rt.fleet.active()) > 0 {
			active = true
			return false
		}
		return true
	})
	return active
}

func anyRuntimeHasChildren() bool {
	has := false
	runtimeRegistry.Range(func(key, _ any) bool {
		if rt, ok := key.(*subagentRuntime); ok && rt.hasChildren() {
			has = true
			return false
		}
		return true
	})
	return has
}

// runtime returns the runtime that owns f, falling back to the default test runtime.
func (f *fleetState) runtime() *subagentRuntime {
	if f != nil && f.rt != nil {
		return f.rt
	}
	return defaultRuntime
}

var defaultRuntime *subagentRuntime

func init() {
	defaultRuntime = &subagentRuntime{
		fleet:           fleet,
		completions:     &completions,
		bg:              defaultBackground,
		children:        map[*childHandle]struct{}{},
		handoffs:        map[*runRecord]*completionHandoff{},
		handoffFallback: handoffReleaseFallback,
		scheduleHandoff: realHandoffTimer,
		slots:           childSlots,
	}
	completions.rt = defaultRuntime
	defaultRuntime.sessionCtx, defaultRuntime.sessionCancel = context.WithCancel(context.Background())
	fleet.rt = defaultRuntime
}

// ensureSessionContext lazily captures this session's identity when a tool is called
// without a preceding session_start (host tests, reloads): the same session-instance
// state session_start seeds.
func (rt *subagentRuntime) ensureSessionContext(ctx sdk.Context) {
	rt.setHostContext(ctx)
	rt.mu.Lock()
	if rt.sessionCtx == nil {
		rt.sessionCtx, rt.sessionCancel = context.WithCancel(context.Background())
		rt.generation++
	}
	needID := rt.sessionID == ""
	needDir := rt.childSessionDir == ""
	needProv := !rt.hasDepth
	rt.mu.Unlock()
	if needID {
		if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
			rt.setParentSessionID(sid)
		}
	}
	if needDir {
		if f, err := ctx.GetSessionFile(); err == nil && f != nil && *f != "" {
			if dir, err := ctx.SessionManager().GetSessionDir(); err == nil && dir != "" {
				rt.setChildSessionDir(dir)
			}
		}
	}
	if needProv {
		if p, found, err := provenance.Read(ctx); err == nil && found {
			rt.setProvenance(p)
		} else if env := provenance.FromEnv(os.Getenv); env.ParentSessionID != "" || env.Role != "" || env.Depth > 0 {
			rt.setProvenance(env)
		}
	}
	rt.registerRuntime()
}

// beginSession re-arms this extension instance for a new logical session. A
// replacement session may reuse the same instance: the prior generation's
// context is cancelled, its link reference released, its completion notifier
// and background gate reset, and fresh session state installed before the
// session_start hook binds handlers.
func (rt *subagentRuntime) beginSession(ctx sdk.Context, dir, id string, prov provenance.Provenance) {
	// A replacement session starts with no inspector open and no stale inspect
	// snapshots inherited from the prior logical session.
	rt.endFleetInspector()
	rt.closeInspectTempFiles()
	// Bump the generation before snapshotting/disposing children: a late child
	// creation that returns from the previous generation is rejected by
	// registerChildForRun instead of registering after the snapshot. Every
	// completion handoff from the prior generation is closed here (invalidating
	// its worker leases exactly once) and the old notifier epoch is cancelled
	// before any pending batch can send to the replacement session.
	rt.mu.Lock()
	rt.generation++
	oldLeases := rt.closeAllHandoffsLocked(handoffClosedGeneration)
	rt.parentActive = false
	rt.mu.Unlock()
	closeActivityLeases(oldLeases)
	rt.completions.reset(nil)
	rt.disposeChildren()
	rt.mu.Lock()
	oldCancel := rt.sessionCancel
	oldLink := rt.linkSess
	oldOp := rt.linkOpOff
	rt.linkSess = nil
	rt.linkOpOff = nil
	rt.sessionCtx, rt.sessionCancel = context.WithCancel(context.Background())
	rt.childSessionDir = dir
	rt.sessionID = id
	rt.delegatedParentID = ""
	rt.depth, rt.hasDepth, rt.role, rt.runID = 0, false, "", ""
	rt.hostCtx, rt.hostCtxSet = ctx, true
	rt.mu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	if oldOp != nil {
		oldOp()
	}
	if oldLink != nil {
		oldLink.Stop()
	}
	rt.bg.release()
	if prov.ParentSessionID != "" || prov.Role != "" || prov.Depth > 0 || prov.RunID != "" {
		rt.setProvenance(prov)
	}
	if id != "" {
		if ls, err := link.StartSession(id); err == nil {
			rt.mu.Lock()
			rt.linkSess = ls
			rt.mu.Unlock()
			rt.bindLinkOperations()
		}
	}
	rt.registerRuntime()
}

func (rt *subagentRuntime) linkSession() *link.Session {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.linkSess
}

// beginFleetInspectorOpen claims this runtime's fleet-inspector overlay; false
// means this logical session already has one open.
func (rt *subagentRuntime) beginFleetInspectorOpen() bool {
	return rt.inspectorOpen.CompareAndSwap(false, true)
}

func (rt *subagentRuntime) endFleetInspector() {
	rt.inspectorOpen.Store(false)
}

func (rt *subagentRuntime) runByID(id string) *runRecord {
	if rt != nil && rt.fleet != nil {
		return rt.fleet.runByID(id)
	}
	return fleet.runByID(id)
}

func (rt *subagentRuntime) currentGeneration() uint64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.generation
}

func (rt *subagentRuntime) registerRuntime() {
	runtimeRegistry.Store(rt, struct{}{})
}

func (rt *subagentRuntime) unregisterRuntime() {
	runtimeRegistry.Delete(rt)
}

func (rt *subagentRuntime) setHostContext(ctx sdk.Context) {
	rt.mu.Lock()
	rt.hostCtx, rt.hostCtxSet = ctx, true
	rt.mu.Unlock()
}
func (rt *subagentRuntime) context() (sdk.Context, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.hostCtx, rt.hostCtxSet
}

func (rt *subagentRuntime) setChildSessionDir(dir string) {
	rt.mu.Lock()
	rt.childSessionDir = dir
	rt.mu.Unlock()
}

func (rt *subagentRuntime) childSessionDirFor() string {
	rt.mu.Lock()
	dir := rt.childSessionDir
	rt.mu.Unlock()
	if dir == "" {
		// TestMain (and tests that do not fire session_start) pin the default.
		if defaultRuntime != nil && rt != defaultRuntime {
			dir = defaultRuntime.childSessionDirFor()
		}
	}
	return dir
}

func (rt *subagentRuntime) setParentSessionID(id string) {
	rt.mu.Lock()
	rt.sessionID = id
	rt.mu.Unlock()
}

// parentSessionIDFor is this session's own id: the parent id its children carry in their
// provenance and the namespace for per-session output artifacts.
func (rt *subagentRuntime) parentSessionIDFor() string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.sessionID
}

func (rt *subagentRuntime) setDelegatedParentID(id string) {
	rt.mu.Lock()
	rt.delegatedParentID = id
	rt.mu.Unlock()
}

// delegatedParent returns the immediate parent session id a delegated child serves.
func (rt *subagentRuntime) delegatedParent() string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.delegatedParentID
}

func (rt *subagentRuntime) setProvenance(p provenance.Provenance) {
	rt.mu.Lock()
	if p.ParentSessionID != "" {
		rt.delegatedParentID = p.ParentSessionID
	}
	if p.Role != "" {
		rt.role = p.Role
	}
	if p.RunID != "" {
		rt.runID = p.RunID
	}
	if p.Depth > 0 || p.RunID != "" || p.ParentSessionID != "" || p.Role != "" {
		rt.depth, rt.hasDepth = p.Depth, true
	}
	rt.mu.Unlock()
}

// depthForChild reports this session's delegation depth: its persisted provenance when it
// is an SDK child, else the legacy env fallback (so old RPC children and unit tests keep
// working).
func (rt *subagentRuntime) depthForChild() int {
	rt.mu.Lock()
	if rt.hasDepth {
		d := rt.depth
		rt.mu.Unlock()
		return d
	}
	rt.mu.Unlock()
	depth, _ := subagentDepth(os.Getenv)
	return depth
}

func (rt *subagentRuntime) roleForChild() string {
	rt.mu.Lock()
	role := rt.role
	rt.mu.Unlock()
	return role
}

func (rt *subagentRuntime) nestedBlocked() string {
	depth := rt.depthForChild()
	_, max := subagentDepth(os.Getenv)
	if depth < max {
		return ""
	}
	return nestedBlockedText(depth, max)
}

func (rt *subagentRuntime) hasChildren() bool {
	rt.childrenMu.Lock()
	defer rt.childrenMu.Unlock()
	return len(rt.children) > 0
}

// registerChildForRun atomically checks that h still belongs to this runtime's
// current session generation before adding it to the disposal set. A child
// creation that was in flight across shutdown/replacement returns false and
// its handle is disposed by the caller without ever becoming live.
func (rt *subagentRuntime) registerChildForRun(h *childHandle) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if h == nil || h.run == nil || rt.generation != h.run.sessionGen {
		return false
	}
	rt.childrenMu.Lock()
	if rt.children == nil {
		rt.children = map[*childHandle]struct{}{}
	}
	rt.children[h] = struct{}{}
	rt.childrenMu.Unlock()
	return true
}

func (rt *subagentRuntime) unregisterChild(h *childHandle) {
	rt.childrenMu.Lock()
	delete(rt.children, h)
	rt.childrenMu.Unlock()
}

func (rt *subagentRuntime) disposeChildren() {
	rt.childrenMu.Lock()
	children := make([]*childHandle, 0, len(rt.children))
	for h := range rt.children {
		children = append(children, h)
	}
	rt.childrenMu.Unlock()
	if len(children) == 0 {
		return
	}
	// All children are disposed concurrently and wait on one shared deadline:
	// N stuck child handlers cost one childDisposeTimeout, not N of them.
	dones := make([]<-chan struct{}, 0, len(children))
	for _, h := range children {
		dones = append(dones, h.startDispose(childDisposeTimeout))
	}
	deadline := time.After(childDisposeTimeout + 100*time.Millisecond)
	for _, done := range dones {
		select {
		case <-done:
		case <-deadline:
			return
		}
	}
}

// shutdown is the session_shutdown cleanup for this extension instance: no later
// detached prompt or child session may outlive the session.
func (rt *subagentRuntime) shutdown() {
	rt.mu.Lock()
	rt.generation++
	oldLeases := rt.closeAllHandoffsLocked(handoffClosedGeneration)
	rt.parentActive = false
	cancel := rt.sessionCancel
	rt.sessionCancel = nil
	rt.sessionCtx = nil
	oldLink := rt.linkSess
	oldOp := rt.linkOpOff
	rt.linkSess = nil
	rt.linkOpOff = nil
	rt.hostCtx, rt.hostCtxSet = sdk.Context{}, false
	rt.mu.Unlock()
	closeActivityLeases(oldLeases)
	rt.completions.reset(nil)
	if cancel != nil {
		cancel()
	}
	rt.fleet.finalizePersist()
	rt.fleet.stopAll()
	rt.disposeChildren()
	rt.bg.release()
	if oldOp != nil {
		oldOp()
	}
	if oldLink != nil {
		oldLink.Stop()
	}
	rt.mu.Lock()
	rt.childSessionDir = ""
	rt.sessionID = ""
	rt.delegatedParentID = ""
	rt.depth, rt.hasDepth, rt.role, rt.runID = 0, false, "", ""
	rt.mu.Unlock()
	rt.endFleetInspector()
	rt.closeInspectTempFiles()
	rt.unregisterRuntime()
}

// Package-level state wrappers: these address the default test runtime (or the legacy
// RPC compatibility path). Extension handlers always use their own runtime.
func setChildSessionDir(dir string) { defaultRuntime.setChildSessionDir(dir) }
func childSessionDirFor() string    { return defaultRuntime.childSessionDirFor() }

func setParentSessionID(id string) { defaultRuntime.setParentSessionID(id) }
func parentSessionIDFor() string   { return defaultRuntime.parentSessionIDFor() }

func setCompletionSenderFor(rt *subagentRuntime, send func(content string, display bool) error) {
	if rt.completions == nil {
		rt.completions = &completionNotifier{rt: rt}
	}
	if rt.completions.rt == nil {
		rt.completions.rt = rt
	}
	rt.completions.reset(send)
}

func setCompletionSender(send func(content string, display bool) error) {
	setCompletionSenderFor(defaultRuntime, send)
}
