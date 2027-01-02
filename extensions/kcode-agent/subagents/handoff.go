package pi_subagents

// Explicit subagent completion handoff.
//
// A detached async run owns one worker lease on its parent session from
// before its child starts until the completion notice has been handed to a
// parent agent turn (agent_start), or a bounded fallback cleans it up. The
// lifecycle:
//
//	running -> settled -> notice_queued -> notice_sent -> closed
//
// A success batched behind the completion debounce owns its lease while
// queued; a failed/stopped/paused notice bypasses the batch but still
// retains its lease until parent takeover. If the parent is already active
// when the notice is sent, the lease closes immediately after the send; if
// the parent is idle, the lease stays until the next parent agent_start,
// with a bounded fallback for a host that lost the event. Replacement or
// shutdown closes every handoff for the old generation exactly once.

import (
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// activityWorkers is the generic activity kind passed to the composed
// extension's activity controller.
const activityWorkers = "workers"

// ActivityLease is one hold on the parent session's keep-awake activity
// coordinator. Close is idempotent.
type ActivityLease interface {
	Close()
}

// ActivityController is the composed extension's generic activity-lease
// controller: the root factory adapts pwr's controller to this small local
// interface so subagents does not import pwr.
type ActivityController interface {
	Acquire(kind string, owner string, display bool) ActivityLease
}

type noopActivityLease struct{}

func (noopActivityLease) Close() {}

type handoffPhase string

const (
	handoffRunning handoffPhase = "running"
	handoffSettled handoffPhase = "settled"
	handoffQueued  handoffPhase = "notice_queued"
	handoffSent    handoffPhase = "notice_sent"
	handoffClosed  handoffPhase = "closed"
)

type handoffCloseReason string

const (
	handoffClosedParentStarted handoffCloseReason = "parent_started"
	handoffClosedParentActive  handoffCloseReason = "parent_active"
	handoffClosedNoNotice      handoffCloseReason = "no_notice"
	handoffClosedNoticeFailed  handoffCloseReason = "notice_failed"
	handoffClosedFallback      handoffCloseReason = "fallback"
	handoffClosedGeneration    handoffCloseReason = "generation_closed"
)

// handoffReleaseFallback bounds a sent notice whose parent turn never starts.
// It matches the pwr release grace so a lost host event cannot keep the
// machine awake forever; the explicit parent-start handoff is the normal
// terminal path.
const handoffReleaseFallback = 30 * time.Second

// handoffTimer is the subset of *time.Timer the handoff fallback uses.
type handoffTimer interface {
	Stop() bool
}

// handoffScheduler creates one fallback timer; tests replace it to fire
// expiry deterministically without sleeping.
type handoffScheduler func(d time.Duration, f func()) handoffTimer

func realHandoffTimer(d time.Duration, f func()) handoffTimer {
	return time.AfterFunc(d, f)
}

// completionHandoff is one detached run's completion ownership. Its fields
// are guarded by the owning runtime's mu.
type completionHandoff struct {
	run        *runRecord
	owner      string
	generation uint64
	lease      ActivityLease
	phase      handoffPhase
	closedAs   handoffCloseReason

	fallbackGeneration uint64
	fallbackTimer      handoffTimer
}

// acquireWorkerHandoff takes one worker lease for run before its child
// goroutine/session starts and registers the run's handoff lifecycle. It is
// a no-op when no activity controller is composed (standalone subagents) or
// when the run belongs to a replaced generation. The lease and the handoff
// are instance-local and keyed by the run.
func (rt *subagentRuntime) acquireWorkerHandoff(run *runRecord) *completionHandoff {
	if rt == nil || run == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.generation != run.sessionGen || rt.activities == nil {
		return nil
	}
	if existing := rt.handoffs[run]; existing != nil {
		return existing
	}
	lease := rt.activities.Acquire(activityWorkers, run.id, true)
	if lease == nil {
		lease = noopActivityLease{}
	}
	if rt.handoffs == nil {
		rt.handoffs = map[*runRecord]*completionHandoff{}
	}
	h := &completionHandoff{
		run:        run,
		owner:      run.id,
		generation: run.sessionGen,
		lease:      lease,
		phase:      handoffRunning,
	}
	rt.handoffs[run] = h
	return h
}

// closeHandoffLocked marks one handoff closed, stops its fallback timer,
// removes it from the live map and returns its lease for closing outside
// rt.mu. Callers hold rt.mu. Closing is idempotent.
func (rt *subagentRuntime) closeHandoffLocked(h *completionHandoff, reason handoffCloseReason) ActivityLease {
	if h == nil || h.phase == handoffClosed {
		return nil
	}
	h.phase = handoffClosed
	h.closedAs = reason
	h.fallbackGeneration++
	if h.fallbackTimer != nil {
		h.fallbackTimer.Stop()
		h.fallbackTimer = nil
	}
	if h.run != nil {
		if cur := rt.handoffs[h.run]; cur == h {
			delete(rt.handoffs, h.run)
		}
	}
	lease := h.lease
	h.lease = nil
	return lease
}

func closeActivityLeases(leases []ActivityLease) {
	for _, lease := range leases {
		if lease != nil {
			lease.Close()
		}
	}
}

// closeAllHandoffsLocked closes every live handoff with reason and returns
// their leases for closing outside rt.mu. Callers hold rt.mu.
func (rt *subagentRuntime) closeAllHandoffsLocked(reason handoffCloseReason) []ActivityLease {
	var leases []ActivityLease
	for _, h := range rt.handoffs {
		if lease := rt.closeHandoffLocked(h, reason); lease != nil {
			leases = append(leases, lease)
		}
	}
	rt.handoffs = map[*runRecord]*completionHandoff{}
	return leases
}

// closeRunHandoff closes the live handoff for run with reason exactly once.
func (rt *subagentRuntime) closeRunHandoff(run *runRecord, reason handoffCloseReason) {
	if rt == nil || run == nil {
		return
	}
	rt.mu.Lock()
	h := rt.handoffs[run]
	lease := rt.closeHandoffLocked(h, reason)
	rt.mu.Unlock()
	if lease != nil {
		lease.Close()
	}
}

// handoffForRun returns the live handoff for run, if any.
func (rt *subagentRuntime) handoffForRun(run *runRecord) *completionHandoff {
	if rt == nil || run == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.handoffs[run]
}

func (rt *subagentRuntime) markHandoffSettled(h *completionHandoff) {
	if rt == nil || h == nil {
		return
	}
	rt.mu.Lock()
	if h.phase == handoffRunning {
		h.phase = handoffSettled
	}
	rt.mu.Unlock()
}

func (rt *subagentRuntime) markHandoffQueued(h *completionHandoff) {
	if rt == nil || h == nil {
		return
	}
	rt.mu.Lock()
	if h.phase == handoffSettled || h.phase == handoffRunning {
		h.phase = handoffQueued
	}
	rt.mu.Unlock()
}

// beginHandoffSend registers every included handoff as pending before the
// notice is sent: the host may start the parent turn reentrantly or on
// another goroutine before send returns. Closed or stale handoffs are
// filtered out (and their leases closed once). The returned slice is the
// subset to format and send.
func (rt *subagentRuntime) beginHandoffSend(items []completionNotice) []completionNotice {
	if rt == nil {
		return items
	}
	rt.mu.Lock()
	kept := make([]completionNotice, 0, len(items))
	var leases []ActivityLease
	for _, item := range items {
		h := item.handoff
		if h == nil {
			kept = append(kept, item)
			continue
		}
		if h.phase == handoffClosed {
			continue
		}
		if h.generation != rt.generation {
			if lease := rt.closeHandoffLocked(h, handoffClosedGeneration); lease != nil {
				leases = append(leases, lease)
			}
			continue
		}
		h.phase = handoffSent
		rt.armFallbackLocked(h)
		kept = append(kept, item)
	}
	rt.mu.Unlock()
	closeActivityLeases(leases)
	return kept
}

// armFallbackLocked arms the single bounded fallback for one sent notice.
func (rt *subagentRuntime) armFallbackLocked(h *completionHandoff) {
	if h.fallbackTimer != nil {
		h.fallbackTimer.Stop()
		h.fallbackTimer = nil
	}
	h.fallbackGeneration++
	generation := h.fallbackGeneration
	after := rt.scheduleHandoff
	if after == nil {
		after = realHandoffTimer
	}
	delay := rt.handoffFallback
	if delay <= 0 {
		delay = handoffReleaseFallback
	}
	h.fallbackTimer = after(delay, func() { rt.expireHandoff(h, generation) })
}

func (rt *subagentRuntime) expireHandoff(h *completionHandoff, generation uint64) {
	if rt == nil || h == nil {
		return
	}
	rt.mu.Lock()
	if h.phase == handoffClosed || h.fallbackGeneration != generation || h.generation != rt.generation {
		rt.mu.Unlock()
		return
	}
	h.fallbackTimer = nil
	lease := rt.closeHandoffLocked(h, handoffClosedFallback)
	rt.mu.Unlock()
	if lease != nil {
		lease.Close()
	}
}

// completeHandoffSend runs after sendMessage returns success. A parent start
// that arrived while send was in flight already closed the handoff, so this
// is a no-op for it; if the parent is active now, the notice joins the run
// lease that is already held and closes its worker lease immediately.
func (rt *subagentRuntime) completeHandoffSend(items []completionNotice) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	var leases []ActivityLease
	for _, item := range items {
		h := item.handoff
		if h == nil || h.phase == handoffClosed {
			continue
		}
		if h.generation != rt.generation {
			if lease := rt.closeHandoffLocked(h, handoffClosedGeneration); lease != nil {
				leases = append(leases, lease)
			}
			continue
		}
		if rt.parentActive {
			if lease := rt.closeHandoffLocked(h, handoffClosedParentActive); lease != nil {
				leases = append(leases, lease)
			}
		}
	}
	rt.mu.Unlock()
	closeActivityLeases(leases)
}

// failHandoffSend closes pending handoffs when delivery failed, had no
// sender, or was invalidated by replacement before the call. A handoff
// already closed by a reentrant parent start is left closed; later send
// results never resurrect or double-release it.
func (rt *subagentRuntime) failHandoffSend(items []completionNotice) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	var leases []ActivityLease
	for _, item := range items {
		h := item.handoff
		if h == nil || h.phase == handoffClosed {
			continue
		}
		reason := handoffClosedNoticeFailed
		if h.generation != rt.generation {
			reason = handoffClosedGeneration
		}
		if lease := rt.closeHandoffLocked(h, reason); lease != nil {
			leases = append(leases, lease)
		}
	}
	rt.mu.Unlock()
	closeActivityLeases(leases)
}

// parentAgentStart observes a parent turn starting. pwr's agent_start handler
// is registered before subagents in the composed extension, so the parent's
// pwr run lease is already held when this closes pending sent notices'
// worker leases. Queued notices not yet sent are not eligible: they are
// still owned by the debounce batch and are handed off when they send.
func (rt *subagentRuntime) parentAgentStart() {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	rt.parentActive = true
	var leases []ActivityLease
	for _, h := range rt.handoffs {
		if h.phase == handoffSent && h.generation == rt.generation {
			if lease := rt.closeHandoffLocked(h, handoffClosedParentStarted); lease != nil {
				leases = append(leases, lease)
			}
		}
	}
	rt.mu.Unlock()
	closeActivityLeases(leases)
}

// parentAgentSettled observes the parent turn ending without touching worker
// leases.
func (rt *subagentRuntime) parentAgentSettled() {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	rt.parentActive = false
	rt.mu.Unlock()
}

// handoffSnapshot returns a handoff's phase and close reason under the
// runtime lock (used by diagnostics and tests).
func (rt *subagentRuntime) handoffSnapshot(h *completionHandoff) (handoffPhase, handoffCloseReason) {
	if rt == nil || h == nil {
		return handoffClosed, ""
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return h.phase, h.closedAs
}

func init() {
	extensionHooks = append(extensionHooks, func(e *sdk.Extension, rt *subagentRuntime) {
		e.OnEvent(sdk.EventAgentStart, func(sdk.Context, map[string]any) (any, error) {
			rt.parentAgentStart()
			return nil, nil
		})
		e.OnEvent(sdk.EventAgentSettled, func(sdk.Context, map[string]any) (any, error) {
			rt.parentAgentSettled()
			return nil, nil
		})
	})
}
