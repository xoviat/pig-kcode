package awake

import (
	"sync"
	"time"
)

// ActivityKind names one class of activity that holds the machine awake.
// Kinds are diagnostic: every activity acquires and closes the same lease
// type through the same coordinator.
type ActivityKind string

const (
	// ActivityRun is an active agent run: agent_start -> agent_settled.
	ActivityRun ActivityKind = "run"
	// ActivityTasks is kcode-shell reporting at least one running task
	// (background or foreground), over its status events.
	ActivityTasks ActivityKind = "tasks"
	// ActivityWorkers is a parent session with a detached async subagent
	// worker whose completion has not yet been handed to a parent turn.
	ActivityWorkers ActivityKind = "workers"
)

// releaseGrace is how long the hold survives after the last lease closes.
// A background task's completion does two things milliseconds apart: it
// closes the task lease, and it queues the resume turn that re-takes a run
// lease. Releasing the instant the count hits zero raced that resume:
// Windows, whose idle timer had already expired during the hold, began an
// idle sleep inside the gap — on 2026-12-17 the sleep transition started
// 73 ms before the completion notification even landed, and the resume's
// in-flight request was suspended with it (the session woke to "Request
// timed out."). The grace gives the resume time to re-take the hold, and a
// lease acquired inside the window cancels the release outright.
const releaseGrace = 30 * time.Second

// timer is the subset of *time.Timer the coordinator uses. Tests replace
// the scheduler to fire grace windows deterministically without sleeping.
type timer interface {
	Stop() bool
}

// afterScheduler creates one grace timer; production uses time.AfterFunc.
type afterScheduler func(d time.Duration, f func()) timer

// Lease is one live hold on a Coordinator. Close is idempotent and safe
// from any goroutine. A lease belongs to the coordinator that made it: a
// stale close after replacement or shutdown is a no-op.
type Lease struct {
	coord   *Coordinator
	id      uint64
	kind    ActivityKind
	owner   string
	display bool
	once    sync.Once
}

// Close releases this lease. Closing a lease more than once has no effect.
func (l *Lease) Close() {
	if l == nil || l.coord == nil {
		return
	}
	l.once.Do(func() { l.coord.closeLease(l) })
}

// Coordinator owns every live lease for one session generation, combines
// them into the engine's single hold, and computes the effective display
// flag, grace timer and status callback from the live leases. It is built
// per session generation; replacing or shutting down a session closes the
// old coordinator instead of reusing it.
type Coordinator struct {
	mu         sync.Mutex
	generation uint64
	engine     *Engine
	onChange   func(held bool)

	leases map[uint64]*Lease
	counts map[ActivityKind]int
	nextID uint64

	held    bool
	display bool // display flag the current hold was taken with (valid while held)

	// releaseDelay is the ordinary last-lease-down grace; releaseGrace in
	// production, overridden by tests that need the window to run or expire
	// deterministically.
	releaseDelay time.Duration
	after        afterScheduler
	// releaseTimer is the armed grace window, nil while none is pending.
	// releaseGeneration stamps each window so a callback already in flight
	// when its window was cancelled cannot release a newer window.
	releaseTimer      timer
	releaseGeneration uint64
	closed            bool
}

// NewCoordinator returns an empty coordinator over engine for one session
// generation. onChange is called (outside the coordinator lock) exactly when
// the combined hold changes, with the new state; nil discards it.
func NewCoordinator(engine *Engine, generation uint64, onChange func(bool)) *Coordinator {
	if onChange == nil {
		onChange = func(bool) {}
	}
	return &Coordinator{
		generation:   generation,
		engine:       engine,
		onChange:     onChange,
		leases:       map[uint64]*Lease{},
		counts:       map[ActivityKind]int{},
		releaseDelay: releaseGrace,
		after: func(d time.Duration, f func()) timer {
			return time.AfterFunc(d, f)
		},
	}
}

// Acquire adds one lease of kind for owner. display requests the display
// hold for this lease; the combined display state is the OR of all live
// leases' flags. The returned lease is distinct for every successful call.
// A closed coordinator accepts no new leases and returns nil.
func (c *Coordinator) Acquire(kind ActivityKind, owner string, display bool) *Lease {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed || c.engine == nil {
		c.mu.Unlock()
		return nil
	}
	c.nextID++
	id := c.nextID
	lease := &Lease{coord: c, id: id, kind: kind, owner: owner, display: display}
	c.leases[id] = lease
	c.counts[kind]++
	report := c.applyLocked()
	c.mu.Unlock()
	if report != nil {
		report()
	}
	return lease
}

// Close invalidates every live lease, cancels the grace window, releases the
// engine hold immediately and clears the status. It is idempotent. Later
// closes of leases from this generation are no-ops.
func (c *Coordinator) Close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.leases = map[uint64]*Lease{}
	c.counts = map[ActivityKind]int{}
	report := c.releaseLocked()
	c.mu.Unlock()
	if report != nil {
		report()
	}
}

// Held reports whether this coordinator is currently holding the machine
// awake (or keeping the hold during its grace window).
func (c *Coordinator) Held() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.held
}

// Counts returns a copy of the live lease counts by activity kind.
func (c *Coordinator) Counts() map[ActivityKind]int {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[ActivityKind]int, len(c.counts))
	for kind, n := range c.counts {
		out[kind] = n
	}
	return out
}

// Generation returns the session generation this coordinator belongs to.
func (c *Coordinator) Generation() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// closeLease removes one live lease and recomputes the combined state.
func (c *Coordinator) closeLease(l *Lease) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	if cur, ok := c.leases[l.id]; !ok || cur != l {
		c.mu.Unlock()
		return
	}
	delete(c.leases, l.id)
	if n := c.counts[l.kind]; n <= 1 {
		delete(c.counts, l.kind)
	} else {
		c.counts[l.kind] = n - 1
	}
	report := c.applyLocked()
	c.mu.Unlock()
	if report != nil {
		report()
	}
}

// applyLocked moves the engine to the combined state and returns the status
// report to run after the lock is released (nil when nothing changed).
// Callers hold c.mu. The engine call runs under the lock: it only records the
// wanted state and wakes the keeper, so no platform work happens here.
//
// The last lease down arms the releaseDelay window instead of releasing: the
// hold — and the status line — stays up until the window elapses untouched,
// and a lease acquired inside it cancels the release.
func (c *Coordinator) applyLocked() func() {
	if len(c.leases) > 0 {
		c.cancelReleaseLocked()
		wantDisplay := false
		for _, lease := range c.leases {
			if lease.display {
				wantDisplay = true
				break
			}
		}
		if c.held && wantDisplay == c.display {
			return nil // nothing to do: same hold, same flags
		}
		if err := c.engine.Acquire(wantDisplay); err != nil {
			return nil // no backend / already stopped: stay as we were
		}
		c.display = wantDisplay
		if c.held {
			return nil // flags re-armed; the hold itself did not change
		}
		c.held = true
		return func() { c.onChange(true) }
	}
	// Nothing is up: release now when the grace is off (or nothing was
	// held to begin with), otherwise arm the window and stay held.
	if !c.held || c.releaseTimer != nil {
		return nil
	}
	if c.releaseDelay <= 0 {
		return c.releaseLocked()
	}
	c.releaseGeneration++
	generation := c.releaseGeneration
	c.releaseTimer = c.after(c.releaseDelay, func() { c.expire(generation) })
	return nil // still held: no status change until the window elapses
}

// cancelReleaseLocked disarms a pending grace window and invalidates any
// callback already in flight for it. Callers hold c.mu.
func (c *Coordinator) cancelReleaseLocked() {
	if c.releaseTimer != nil {
		c.releaseTimer.Stop()
		c.releaseTimer = nil
	}
	c.releaseGeneration++
}

// releaseLocked drops the engine hold immediately — no grace — and returns
// the status report to run after the lock is released (nil when nothing was
// held). Callers hold c.mu.
func (c *Coordinator) releaseLocked() func() {
	c.cancelReleaseLocked()
	if !c.held {
		return nil
	}
	if c.engine != nil {
		c.engine.Release()
	}
	c.display = false
	c.held = false
	return func() { c.onChange(false) }
}

// expire is a grace window firing. It re-checks under the lock: a lease that
// came back has already cancelled this window (or is one lock away from
// re-taking the hold), and a stale callback whose window was replaced must
// not release the newer one early.
func (c *Coordinator) expire(generation uint64) {
	c.mu.Lock()
	if c.closed || len(c.leases) > 0 || c.releaseGeneration != generation || c.releaseTimer == nil {
		c.mu.Unlock()
		return
	}
	c.releaseTimer = nil
	report := c.releaseLocked()
	c.mu.Unlock()
	if report != nil {
		report()
	}
}
