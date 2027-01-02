package pi_subagents

import (
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/provenance"
)

// fakeActivityController models the composed extension's generic activity
// lease controller. Leases are distinct, close is idempotent, and every event
// records enough order to assert handoff never releases early.
type fakeActivityLease struct {
	ctrl    *fakeActivityController
	kind    string
	owner   string
	display bool
	once    sync.Once
}

func (l *fakeActivityLease) Close() {
	if l == nil || l.ctrl == nil {
		return
	}
	l.once.Do(func() { l.ctrl.closeLease(l) })
}

type fakeActivityController struct {
	mu       sync.Mutex
	active   int
	acquires int
	closes   int
	byKind   map[string]int
	log      []string
	leases   []*fakeActivityLease
	closed   map[*fakeActivityLease]bool
}

func newFakeActivityController() *fakeActivityController {
	return &fakeActivityController{
		byKind: map[string]int{},
		closed: map[*fakeActivityLease]bool{},
	}
}

func (c *fakeActivityController) Acquire(kind string, owner string, display bool) ActivityLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	lease := &fakeActivityLease{ctrl: c, kind: kind, owner: owner, display: display}
	c.leases = append(c.leases, lease)
	c.acquires++
	c.active++
	c.byKind[kind]++
	c.log = append(c.log, "acquire:"+kind+":"+owner)
	return lease
}

func (c *fakeActivityController) closeLease(l *fakeActivityLease) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed[l] {
		return
	}
	c.closed[l] = true
	c.closes++
	if c.active > 0 {
		c.active--
	}
	if c.byKind[l.kind] > 0 {
		c.byKind[l.kind]--
	}
	c.log = append(c.log, "close:"+l.kind+":"+l.owner)
}

func (c *fakeActivityController) record(event string) {
	c.mu.Lock()
	c.log = append(c.log, event)
	c.mu.Unlock()
}

func (c *fakeActivityController) snapshot() (active, acquires, closes int, log []string, byKind map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	logs := append([]string(nil), c.log...)
	kinds := make(map[string]int, len(c.byKind))
	for k, v := range c.byKind {
		kinds[k] = v
	}
	return c.active, c.acquires, c.closes, logs, kinds
}

func (c *fakeActivityController) count() (active, acquires, closes int) {
	active, acquires, closes, _, _ = c.snapshot()
	return
}

func (c *fakeActivityController) leaseCopies() []fakeActivityLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]fakeActivityLease, 0, len(c.leases))
	for _, l := range c.leases {
		out = append(out, fakeActivityLease{kind: l.kind, owner: l.owner, display: l.display})
	}
	return out
}

func indexOfEvent(events []string, target string) int {
	for i, event := range events {
		if event == target {
			return i
		}
	}
	return -1
}

func indexOfPrefix(events []string, prefix string) int {
	for i, event := range events {
		if strings.HasPrefix(event, prefix) {
			return i
		}
	}
	return -1
}

// fakeHandoffTimer is a deterministic fallback timer: fire runs an active
// timer; invoke runs its callback even if Stop was called, simulating a
// callback already in flight.
type fakeHandoffTimer struct {
	mu      sync.Mutex
	delay   time.Duration
	fn      func()
	stopped bool
}

func (t *fakeHandoffTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	was := !t.stopped
	t.stopped = true
	return was
}

func (t *fakeHandoffTimer) fire() {
	t.mu.Lock()
	stopped, fn := t.stopped, t.fn
	t.mu.Unlock()
	if !stopped {
		fn()
	}
}

func (t *fakeHandoffTimer) invoke() {
	t.mu.Lock()
	fn := t.fn
	t.mu.Unlock()
	fn()
}

func (t *fakeHandoffTimer) state() (delay time.Duration, stopped bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.delay, t.stopped
}

type fakeHandoffScheduler struct {
	mu     sync.Mutex
	timers []*fakeHandoffTimer
}

func (s *fakeHandoffScheduler) after(d time.Duration, fn func()) handoffTimer {
	t := &fakeHandoffTimer{delay: d, fn: fn}
	s.mu.Lock()
	s.timers = append(s.timers, t)
	s.mu.Unlock()
	return t
}

func (s *fakeHandoffScheduler) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.timers)
}

func (s *fakeHandoffScheduler) last() *fakeHandoffTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.timers) == 0 {
		return nil
	}
	return s.timers[len(s.timers)-1]
}

func newHandoffRuntime(t *testing.T, controller ActivityController) (*subagentRuntime, *fakeHandoffScheduler) {
	t.Helper()
	rt := newSubagentRuntime()
	rt.activities = controller
	sched := &fakeHandoffScheduler{}
	rt.scheduleHandoff = sched.after
	rt.handoffFallback = handoffReleaseFallback
	t.Cleanup(rt.shutdown)
	return rt, sched
}

func useChildRunner(rt *subagentRuntime, fn func(done <-chan struct{}, req childRequest) (childResult, error)) {
	rt.childRunner = fn
}

func waitHandoffPhase(t *testing.T, rt *subagentRuntime, h *completionHandoff, want handoffPhase) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if phase, _ := rt.handoffSnapshot(h); phase == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	phase, reason := rt.handoffSnapshot(h)
	t.Fatalf("handoff phase = %s (%s), want %s", phase, reason, want)
}

func waitHandoffClosed(t *testing.T, rt *subagentRuntime, h *completionHandoff) handoffCloseReason {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if phase, reason := rt.handoffSnapshot(h); phase == handoffClosed {
			return reason
		}
		time.Sleep(2 * time.Millisecond)
	}
	phase, reason := rt.handoffSnapshot(h)
	t.Fatalf("handoff phase = %s (%s), want closed", phase, reason)
	return ""
}

type handoffNoticeCall struct {
	content string
	display bool
}

func waitNotice(t *testing.T, ch <-chan handoffNoticeCall) handoffNoticeCall {
	t.Helper()
	select {
	case n := <-ch:
		return n
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for completion notice")
		return handoffNoticeCall{}
	}
}

func TestHandoffIdleParentHoldsUntilParentStart(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	notices := make(chan handoffNoticeCall, 4)
	rt.completions.reset(func(content string, display bool) error {
		active, _, closes, _, _ := ctrl.snapshot()
		if active != 1 || closes != 0 {
			t.Errorf("send ran with active=%d closes=%d, want continuous worker hold", active, closes)
		}
		ctrl.record("send")
		notices <- handoffNoticeCall{content, display}
		return nil
	})
	started := make(chan struct{})
	release := make(chan struct{})
	useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
		active, acquires, closes := ctrl.count()
		if active != 1 || acquires != 1 || closes != 0 {
			t.Errorf("child start with active=%d acquires=%d closes=%d, want parent hold acquired first", active, acquires, closes)
		}
		ctrl.record("child-start")
		close(started)
		select {
		case <-release:
			ctrl.record("child-end")
			return childResult{Stdout: "the answer"}, nil
		case <-done:
			return childResult{}, errCancelled
		}
	})

	run := rt.fleet.beginRun("single", "scout", "t", "/work")
	rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	<-started
	active, acquires, closes, logs, kinds := ctrl.snapshot()
	if active != 1 || acquires != 1 || closes != 0 || kinds[activityWorkers] != 1 {
		t.Fatalf("after launch: active=%d acquires=%d closes=%d kinds=%v", active, acquires, closes, kinds)
	}
	leases := ctrl.leaseCopies()
	if len(leases) != 1 || leases[0].kind != activityWorkers || leases[0].owner != run.id || !leases[0].display {
		t.Fatalf("worker lease = %+v, want workers/%s/display", leases, run.id)
	}

	h := rt.handoffForRun(run)
	if h == nil {
		t.Fatal("run has no completion handoff")
	}
	if phase, _ := rt.handoffSnapshot(h); phase != handoffRunning {
		t.Fatalf("phase while child runs = %s, want running", phase)
	}

	close(release)
	waitState(t, run, stateComplete)
	waitHandoffPhase(t, rt, h, handoffQueued)
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 1 || acquires != 1 || closes != 0 {
		t.Fatalf("lease released while notice queued: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	if sched.count() != 0 {
		t.Fatalf("fallback armed before send: %d timers", sched.count())
	}

	rt.completions.flush()
	call := waitNotice(t, notices)
	if call.content != "Background task completed: **scout**\n\nthe answer" || !call.display {
		t.Fatalf("notice = %q display=%v", call.content, call.display)
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 1 || acquires != 1 || closes != 0 {
		t.Fatalf("lease released on send to idle parent: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	if phase, reason := rt.handoffSnapshot(h); phase != handoffSent || reason != "" {
		t.Fatalf("phase after send = %s (%s), want notice_sent", phase, reason)
	}
	if sched.count() != 1 {
		t.Fatalf("fallback timers = %d, want 1", sched.count())
	}
	timer := sched.last()
	if delay, stopped := timer.state(); delay != handoffReleaseFallback || stopped {
		t.Fatalf("fallback timer state = delay %v stopped %v, want active %v", delay, stopped, handoffReleaseFallback)
	}

	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
		t.Fatalf("close reason = %s, want parent_started", reason)
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("after parent start: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
	}
	if _, stopped := timer.state(); !stopped {
		t.Fatal("parent start did not cancel the fallback timer")
	}
	_, _, _, logs, _ = ctrl.snapshot()
	acquire := indexOfPrefix(logs, "acquire:workers:")
	childStart := indexOfEvent(logs, "child-start")
	childEnd := indexOfEvent(logs, "child-end")
	send := indexOfEvent(logs, "send")
	closeIndex := indexOfPrefix(logs, "close:workers:")
	if acquire < 0 || childStart < 0 || childEnd < 0 || send < 0 || closeIndex < 0 ||
		!(acquire < childStart && childStart < childEnd && childEnd < send && send < closeIndex) {
		t.Fatalf("hold order = %v, want acquire < child-start < child-end < send < close", logs)
	}

	// A late/duplicate parent start never reacquires or double-releases.
	rt.parentAgentStart()
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("late parent start changed counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
}

func TestHandoffParentAlreadyActiveClosesAfterSend(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	runLease := ctrl.Acquire("run", "agent", false) // the pwr run lease already held
	rt.parentAgentStart()
	notices := make(chan handoffNoticeCall, 2)
	rt.completions.reset(func(content string, display bool) error {
		active, acquires, closes, _, _ := ctrl.snapshot()
		if active != 2 || acquires != 2 || closes != 0 {
			t.Errorf("send with parent active: active=%d acquires=%d closes=%d, want run+worker", active, acquires, closes)
		}
		notices <- handoffNoticeCall{content, display}
		return nil
	})
	useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
		return childResult{Stdout: "done"}, nil
	})
	run := rt.fleet.beginRun("single", "scout", "t", "/work")
	rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	waitState(t, run, stateComplete)
	h := rt.handoffForRun(run)
	waitHandoffPhase(t, rt, h, handoffQueued)
	rt.completions.flush()
	waitNotice(t, notices)
	if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentActive {
		t.Fatalf("close reason = %s, want parent_active", reason)
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 1 || acquires != 2 || closes != 1 {
		t.Fatalf("after active-parent send: active=%d acquires=%d closes=%d, want 1,2,1", active, acquires, closes)
	}
	if timer := sched.last(); timer == nil {
		t.Fatal("send did not arm fallback before success was known")
	} else if _, stopped := timer.state(); !stopped {
		t.Fatal("active-parent close did not cancel fallback timer")
	}
	rt.parentAgentSettled()
	runLease.Close()
}

func TestHandoffReentrantParentStartDuringSend(t *testing.T) {
	t.Run("agent_start inside send callback", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		rt.completions.reset(func(string, bool) error {
			rt.parentAgentStart() // reentrant: closes the handoff registered before send
			return nil
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		h := rt.handoffForRun(run)
		waitHandoffPhase(t, rt, h, handoffQueued)
		rt.completions.flush()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
			t.Fatalf("close reason = %s, want parent_started", reason)
		}
		if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("reentrant send close: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
	})

	t.Run("agent_start while send is blocked", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		entered := make(chan struct{})
		releaseSend := make(chan struct{})
		rt.completions.reset(func(string, bool) error {
			close(entered)
			<-releaseSend
			return nil
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		h := rt.handoffForRun(run)
		waitHandoffPhase(t, rt, h, handoffQueued)
		flushed := make(chan struct{})
		go func() {
			defer close(flushed)
			rt.completions.flush()
		}()
		<-entered
		// The handoff is registered as pending before send returns; a parent
		// start on another goroutine closes it while the send is in flight.
		if phase, _ := rt.handoffSnapshot(h); phase != handoffSent {
			t.Fatalf("phase during send = %s, want notice_sent", phase)
		}
		rt.parentAgentStart()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
			t.Fatalf("close reason = %s, want parent_started", reason)
		}
		if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("while send blocked: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
		close(releaseSend)
		<-flushed
		if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("send return resurrected/double-released: active=%d acquires=%d closes=%d", active, acquires, closes)
		}
	})

	t.Run("send failure after reentrant parent start", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		rt.completions.reset(func(string, bool) error {
			rt.parentAgentStart()
			return errors.New("send failed after start")
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		h := rt.handoffForRun(run)
		waitHandoffPhase(t, rt, h, handoffQueued)
		rt.completions.flush()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
			t.Fatalf("close reason = %s, want parent_started (not notice_failed)", reason)
		}
		if active, _, closes, _, _ := ctrl.snapshot(); active != 0 || closes != 1 {
			t.Fatalf("counts: active=%d closes=%d, want 0,1", active, closes)
		}
	})
}

func TestHandoffGroupedCompletionsKeepIndependentLeases(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	var mu sync.Mutex
	var sent []handoffNoticeCall
	rt.completions.reset(func(content string, display bool) error {
		active, _, closes, _, _ := ctrl.snapshot()
		if active != 2 || closes != 0 {
			t.Errorf("grouped send with active=%d closes=%d, want 2,0", active, closes)
		}
		mu.Lock()
		sent = append(sent, handoffNoticeCall{content, display})
		mu.Unlock()
		return nil
	})
	started := make(chan string, 2)
	releases := map[string]chan struct{}{
		"one": make(chan struct{}),
		"two": make(chan struct{}),
	}
	useChildRunner(rt, func(done <-chan struct{}, req childRequest) (childResult, error) {
		key := "one"
		if strings.Contains(req.Stdin, "two") {
			key = "two"
		}
		started <- key
		select {
		case <-releases[key]:
			return childResult{Stdout: key}, nil
		case <-done:
			return childResult{}, errCancelled
		}
	})
	one := rt.fleet.beginRun("single", "scout", "one", "/work")
	two := rt.fleet.beginRun("single", "worker", "two", "/work")
	rt.startAsyncRunOn(one, "/work", &AgentConfig{Name: "scout"}, "one", "")
	rt.startAsyncRunOn(two, "/work", &AgentConfig{Name: "worker"}, "two", "")
	<-started
	<-started
	if active, acquires, closes, _, kinds := ctrl.snapshot(); active != 2 || acquires != 2 || closes != 0 || kinds[activityWorkers] != 2 {
		t.Fatalf("after two launches: active=%d acquires=%d closes=%d kinds=%v", active, acquires, closes, kinds)
	}
	hOne := rt.handoffForRun(one)
	hTwo := rt.handoffForRun(two)
	leases := ctrl.leaseCopies()
	if len(leases) != 2 || leases[0].owner == leases[1].owner {
		t.Fatalf("leases = %+v, want distinct owners", leases)
	}

	close(releases["one"])
	waitState(t, one, stateComplete)
	waitHandoffPhase(t, rt, hOne, handoffQueued)
	if active, _, closes, _, _ := ctrl.snapshot(); active != 2 || closes != 0 {
		t.Fatalf("first completion affected the other worker: active=%d closes=%d", active, closes)
	}
	if phase, _ := rt.handoffSnapshot(hTwo); phase != handoffRunning {
		t.Fatalf("second handoff phase = %s, want running", phase)
	}

	close(releases["two"])
	waitState(t, two, stateComplete)
	waitHandoffPhase(t, rt, hTwo, handoffQueued)
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 2 || acquires != 2 || closes != 0 {
		t.Fatalf("before grouped send: active=%d acquires=%d closes=%d, want 2,2,0", active, acquires, closes)
	}
	rt.completions.flush()
	mu.Lock()
	got := append([]handoffNoticeCall(nil), sent...)
	mu.Unlock()
	if len(got) != 1 || !strings.Contains(got[0].content, "Background tasks completed (2): **scout**, **worker**") {
		t.Fatalf("grouped notice = %+v", got)
	}
	if active, _, closes, _, _ := ctrl.snapshot(); active != 2 || closes != 0 {
		t.Fatalf("grouped send released a worker early: active=%d closes=%d", active, closes)
	}
	if sched.count() != 2 {
		t.Fatalf("fallback timers = %d, want one per sent handoff", sched.count())
	}

	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, hOne); reason != handoffClosedParentStarted {
		t.Fatalf("first close reason = %s", reason)
	}
	if reason := waitHandoffClosed(t, rt, hTwo); reason != handoffClosedParentStarted {
		t.Fatalf("second close reason = %s", reason)
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 2 || closes != 2 {
		t.Fatalf("after parent start: active=%d acquires=%d closes=%d, want 0,2,2", active, acquires, closes)
	}
}

func TestHandoffImmediateNoticesRetainLeaseUntilParentStart(t *testing.T) {
	t.Run("failure", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		notices := make(chan handoffNoticeCall, 2)
		rt.completions.reset(func(content string, display bool) error {
			if active, _, closes := ctrl.count(); active != 1 || closes != 0 {
				t.Errorf("failure send active=%d closes=%d, want 1,0", active, closes)
			}
			notices <- handoffNoticeCall{content, display}
			return nil
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Exit: 2, Stderr: "boom"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		call := waitNotice(t, notices) // immediate: no flush
		if !strings.Contains(call.content, "Background task failed: **scout**") || !strings.Contains(call.content, "boom") {
			t.Fatalf("failure notice = %q", call.content)
		}
		waitState(t, run, stateFailed)
		h := rt.handoffForRun(run)
		if phase, _ := rt.handoffSnapshot(h); phase != handoffSent {
			t.Fatalf("failure handoff phase = %s, want notice_sent", phase)
		}
		if active, _, closes := ctrl.count(); active != 1 || closes != 0 {
			t.Fatalf("failure notice released lease before parent start: active=%d closes=%d", active, closes)
		}
		rt.parentAgentStart()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
			t.Fatalf("failure close reason = %s", reason)
		}
		if active, _, closes := ctrl.count(); active != 0 || closes != 1 {
			t.Fatalf("after parent start: active=%d closes=%d", active, closes)
		}
	})

	for _, tc := range []struct {
		name   string
		intent runState
		word   string
	}{
		{name: "stop", intent: stateStopped, word: "stopped"},
		{name: "paused", intent: statePaused, word: "paused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := newFakeActivityController()
			rt, _ := newHandoffRuntime(t, ctrl)
			rt.completions.setBatchWindow(time.Hour, time.Hour)
			notices := make(chan handoffNoticeCall, 2)
			rt.completions.reset(func(content string, display bool) error {
				notices <- handoffNoticeCall{content, display}
				return nil
			})
			started := make(chan struct{})
			useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
				close(started)
				<-done
				return childResult{}, errCancelled
			})
			run := rt.fleet.beginRun("single", "scout", "t", "/work")
			rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
			<-started
			run.terminate(tc.intent)
			call := waitNotice(t, notices)
			if !strings.Contains(call.content, "Background task "+tc.word+": **scout**") {
				t.Fatalf("%s notice = %q", tc.name, call.content)
			}
			h := rt.handoffForRun(run)
			if active, _, closes := ctrl.count(); active != 1 || closes != 0 {
				t.Fatalf("%s notice released lease before parent start: active=%d closes=%d", tc.name, active, closes)
			}
			rt.parentAgentStart()
			if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
				t.Fatalf("%s close reason = %s", tc.name, reason)
			}
		})
	}
}

func TestHandoffNoNoticeAndStartErrorPaths(t *testing.T) {
	t.Run("no notice closes once without sending", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, sched := newHandoffRuntime(t, ctrl)
		sent := make(chan string, 1)
		rt.completions.reset(func(content string, _ bool) error {
			sent <- content
			return nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		run.setTurnNotice("")
		h := rt.acquireWorkerHandoff(run)
		if h == nil {
			t.Fatal("acquireWorkerHandoff returned nil with a controller")
		}
		st := run.addStep("scout", "t", "")
		st.finish(stateComplete, "ok", "", "", 0)
		notifyTurnEnd(run)
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedNoNotice {
			t.Fatalf("close reason = %s, want no_notice", reason)
		}
		if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("counts: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
		if got := sched.count(); got != 0 {
			t.Fatalf("no-notice path armed %d timers, want none", got)
		}
		select {
		case content := <-sent:
			t.Fatalf("no-notice path sent %q", content)
		default:
		}
	})

	t.Run("start error retains notice lease until parent start", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		notices := make(chan handoffNoticeCall, 2)
		rt.completions.reset(func(content string, display bool) error {
			notices <- handoffNoticeCall{content, display}
			return nil
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{}, errors.New("child could not start")
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		call := waitNotice(t, notices)
		if !strings.Contains(call.content, "could not start scout: child could not start") {
			t.Fatalf("start error notice = %q", call.content)
		}
		h := rt.handoffForRun(run)
		if active, _, closes := ctrl.count(); active != 1 || closes != 0 {
			t.Fatalf("start error released lease before parent start: active=%d closes=%d", active, closes)
		}
		rt.parentAgentStart()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
			t.Fatalf("start error close reason = %s", reason)
		}
	})
}

func TestHandoffNilSenderAndSendFailureCloseLeaseOnce(t *testing.T) {
	t.Run("nil sender", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, sched := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		rt.completions.reset(nil)
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		h := rt.handoffForRun(run)
		waitHandoffPhase(t, rt, h, handoffQueued)
		rt.completions.flush()
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedNoticeFailed {
			t.Fatalf("close reason = %s, want notice_failed", reason)
		}
		if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("counts: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
		if got := sched.count(); got != 0 {
			t.Fatalf("nil sender armed %d fallback timers, want none", got)
		}
		rt.parentAgentStart()
		if active, _, closes := ctrl.count(); active != 0 || closes != 1 {
			t.Fatalf("late parent start changed counts: active=%d closes=%d", active, closes)
		}
	})

	t.Run("send failure", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, sched := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		attempts := make(chan struct{}, 2)
		rt.completions.reset(func(string, bool) error {
			attempts <- struct{}{}
			return errors.New("send failed")
		})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		h := rt.handoffForRun(run)
		waitHandoffPhase(t, rt, h, handoffQueued)
		rt.completions.flush()
		select {
		case <-attempts:
		case <-time.After(2 * time.Second):
			t.Fatal("send was not attempted")
		}
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedNoticeFailed {
			t.Fatalf("close reason = %s, want notice_failed", reason)
		}
		if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("counts: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
		if timer := sched.last(); timer == nil {
			t.Fatal("send attempt did not arm fallback before delivery result")
		} else if _, stopped := timer.state(); !stopped {
			t.Fatal("failed send left fallback timer armed")
		}
		select {
		case <-attempts:
			t.Fatal("notifier retried a failed send")
		default:
		}
	})

	t.Run("immediate failure with nil sender", func(t *testing.T) {
		ctrl := newFakeActivityController()
		rt, _ := newHandoffRuntime(t, ctrl)
		rt.completions.setBatchWindow(time.Hour, time.Hour)
		rt.completions.reset(nil)
		releaseFailure := make(chan struct{})
		useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
			<-releaseFailure
			return childResult{Exit: 1, Stderr: "nope"}, nil
		})
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		h := rt.handoffForRun(run)
		close(releaseFailure)
		waitState(t, run, stateFailed)
		if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedNoticeFailed {
			t.Fatalf("close reason = %s, want notice_failed", reason)
		}
		if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
			t.Fatalf("counts: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
		}
	})
}

func TestHandoffFallbackExpiryAndLateParentStart(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	rt.completions.reset(func(string, bool) error { return nil })
	useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
		return childResult{Stdout: "ok"}, nil
	})

	first := rt.fleet.beginRun("single", "scout", "one", "/work")
	rt.startAsyncRunOn(first, "/work", &AgentConfig{Name: "scout"}, "one", "")
	waitState(t, first, stateComplete)
	hFirst := rt.handoffForRun(first)
	waitHandoffPhase(t, rt, hFirst, handoffQueued)
	rt.completions.flush()
	if phase, _ := rt.handoffSnapshot(hFirst); phase != handoffSent {
		t.Fatalf("first phase = %s, want notice_sent", phase)
	}
	if sched.count() != 1 {
		t.Fatalf("fallback timers = %d, want 1", sched.count())
	}
	timer := sched.last()
	if delay, stopped := timer.state(); delay != 30*time.Second || stopped {
		t.Fatalf("fallback timer = %v/%v, want active 30s", delay, stopped)
	}
	timer.fire()
	if reason := waitHandoffClosed(t, rt, hFirst); reason != handoffClosedFallback {
		t.Fatalf("fallback close reason = %s", reason)
	}
	if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("after fallback: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
	}

	// A late parent start after fallback neither reacquires nor double-releases.
	rt.parentAgentStart()
	if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("late parent start after fallback: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	rt.parentAgentSettled()

	second := rt.fleet.beginRun("single", "scout", "two", "/work")
	rt.startAsyncRunOn(second, "/work", &AgentConfig{Name: "scout"}, "two", "")
	waitState(t, second, stateComplete)
	hSecond := rt.handoffForRun(second)
	waitHandoffPhase(t, rt, hSecond, handoffQueued)
	rt.completions.flush()
	timer2 := sched.last()
	if timer2 == timer {
		t.Fatal("second send reused the first fallback timer")
	}
	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, hSecond); reason != handoffClosedParentStarted {
		t.Fatalf("second close reason = %s", reason)
	}
	if _, stopped := timer2.state(); !stopped {
		t.Fatal("parent start did not stop fallback timer")
	}
	timer2.invoke() // stale callback already in flight after stop/parent start
	if active, acquires, closes := ctrl.count(); active != 0 || acquires != 2 || closes != 2 {
		t.Fatalf("stale fallback callback changed counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
}

func TestHandoffReplacementCleansQueuedSentAndRunning(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	var mu sync.Mutex
	var sent []string
	rt.completions.reset(func(content string, _ bool) error {
		mu.Lock()
		sent = append(sent, content)
		mu.Unlock()
		return nil
	})
	block := make(chan struct{})
	useChildRunner(rt, func(done <-chan struct{}, req childRequest) (childResult, error) {
		switch {
		case strings.Contains(req.Stdin, "running"):
			select {
			case <-block:
				return childResult{Stdout: "running-answer"}, nil
			case <-done:
				return childResult{}, errCancelled
			}
		case strings.Contains(req.Stdin, "old-queued"):
			return childResult{Stdout: "queued-answer"}, nil
		case strings.Contains(req.Stdin, "new"):
			return childResult{Stdout: "new-answer"}, nil
		default:
			return childResult{Stdout: "sent-answer"}, nil
		}
	})

	// One sent notice awaiting the parent turn.
	sentRun := rt.fleet.beginRun("single", "scout", "old-sent", "/work")
	rt.startAsyncRunOn(sentRun, "/work", &AgentConfig{Name: "scout"}, "old-sent", "")
	waitState(t, sentRun, stateComplete)
	hSent := rt.handoffForRun(sentRun)
	waitHandoffPhase(t, rt, hSent, handoffQueued)
	rt.completions.flush()
	waitHandoffPhase(t, rt, hSent, handoffSent)

	// One success queued behind the debounce batch.
	queuedRun := rt.fleet.beginRun("single", "scout", "old-queued", "/work")
	rt.startAsyncRunOn(queuedRun, "/work", &AgentConfig{Name: "scout"}, "old-queued", "")
	waitState(t, queuedRun, stateComplete)
	hQueued := rt.handoffForRun(queuedRun)
	waitHandoffPhase(t, rt, hQueued, handoffQueued)

	// One run still live with a running handoff.
	runningRun := rt.fleet.beginRun("single", "scout", "running", "/work")
	rt.startAsyncRunOn(runningRun, "/work", &AgentConfig{Name: "scout"}, "running", "")
	waitState(t, runningRun, stateRunning)
	hRunning := rt.handoffForRun(runningRun)

	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 3 || acquires != 3 || closes != 0 {
		t.Fatalf("before replacement: active=%d acquires=%d closes=%d, want 3,3,0", active, acquires, closes)
	}
	oldTimer := sched.last()

	rt.beginSession(sdkContext(), "", "", provenance.Provenance{})
	rt.completions.reset(func(content string, _ bool) error {
		mu.Lock()
		sent = append(sent, content)
		mu.Unlock()
		return nil
	})
	for _, tc := range []struct {
		name string
		h    *completionHandoff
	}{{"sent", hSent}, {"queued", hQueued}, {"running", hRunning}} {
		if reason := waitHandoffClosed(t, rt, tc.h); reason != handoffClosedGeneration {
			t.Fatalf("%s close reason = %s, want generation_closed", tc.name, reason)
		}
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 3 || closes != 3 {
		t.Fatalf("after replacement: active=%d acquires=%d closes=%d, want 0,3,3", active, acquires, closes)
	}
	if oldTimer != nil {
		if _, stopped := oldTimer.state(); !stopped {
			t.Fatal("replacement left an old fallback timer armed")
		}
		oldTimer.invoke() // stale fallback callback
	}
	mu.Lock()
	gotSent := append([]string(nil), sent...)
	mu.Unlock()
	if len(gotSent) != 1 || !strings.Contains(gotSent[0], "sent-answer") || strings.Contains(gotSent[0], "queued-answer") {
		t.Fatalf("replacement sent queued old notice: %v", gotSent)
	}

	// Old running child settling after replacement cannot affect the new generation.
	close(block)
	waitState(t, runningRun, stateComplete)
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 3 || closes != 3 {
		t.Fatalf("old run settle changed counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}

	// The replacement generation acquires and hands off its own lease.
	newRun := rt.fleet.beginRun("single", "scout", "new", "/work")
	rt.startAsyncRunOn(newRun, "/work", &AgentConfig{Name: "scout"}, "new", "")
	waitState(t, newRun, stateComplete)
	hNew := rt.handoffForRun(newRun)
	waitHandoffPhase(t, rt, hNew, handoffQueued)
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 1 || acquires != 4 || closes != 3 {
		t.Fatalf("new generation acquire: active=%d acquires=%d closes=%d, want 1,4,3", active, acquires, closes)
	}
	rt.completions.flush()
	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, hNew); reason != handoffClosedParentStarted {
		t.Fatalf("new generation close reason = %s", reason)
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 4 || closes != 4 {
		t.Fatalf("after new handoff: active=%d acquires=%d closes=%d, want 0,4,4", active, acquires, closes)
	}
	mu.Lock()
	gotSent = append([]string(nil), sent...)
	mu.Unlock()
	if len(gotSent) != 2 || !strings.Contains(gotSent[1], "new-answer") || strings.Contains(gotSent[1], "queued-answer") || strings.Contains(gotSent[1], "sent-answer") {
		t.Fatalf("new generation notice = %v", gotSent)
	}
}

func TestHandoffReplacementDuringInFlightSendClosesOnce(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, _ := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	entered := make(chan struct{})
	releaseSend := make(chan struct{})
	rt.completions.reset(func(string, bool) error {
		close(entered)
		<-releaseSend
		return nil
	})
	useChildRunner(rt, func(done <-chan struct{}, _ childRequest) (childResult, error) {
		return childResult{Stdout: "ok"}, nil
	})
	run := rt.fleet.beginRun("single", "scout", "t", "/work")
	rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	waitState(t, run, stateComplete)
	h := rt.handoffForRun(run)
	waitHandoffPhase(t, rt, h, handoffQueued)
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		// Flush captures the old epoch, then blocks inside the sender.
		rt.completions.flush()
	}()
	<-entered
	flat := make(chan struct{})
	go func() {
		defer close(flat)
		rt.beginSession(sdkContext(), "", "", provenance.Provenance{})
	}()
	if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedGeneration {
		t.Fatalf("in-flight send close reason = %s, want generation_closed", reason)
	}
	<-flat
	close(releaseSend)
	<-flushed
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("after in-flight send replacement: active=%d acquires=%d closes=%d, want 0,1,1", active, acquires, closes)
	}
}

func TestHandoffShutdownClosesAllStatesExactlyOnce(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, sched := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	var mu sync.Mutex
	sends := 0
	rt.completions.reset(func(string, bool) error {
		mu.Lock()
		sends++
		mu.Unlock()
		return nil
	})
	block := make(chan struct{})
	useChildRunner(rt, func(done <-chan struct{}, req childRequest) (childResult, error) {
		if strings.Contains(req.Stdin, "running") {
			select {
			case <-block:
				return childResult{Stdout: "r"}, nil
			case <-done:
				return childResult{}, errCancelled
			}
		}
		return childResult{Stdout: "ok"}, nil
	})

	sentRun := rt.fleet.beginRun("single", "scout", "sent", "/work")
	rt.startAsyncRunOn(sentRun, "/work", &AgentConfig{Name: "scout"}, "sent", "")
	waitState(t, sentRun, stateComplete)
	hSent := rt.handoffForRun(sentRun)
	waitHandoffPhase(t, rt, hSent, handoffQueued)
	rt.completions.flush()

	queuedRun := rt.fleet.beginRun("single", "scout", "queued", "/work")
	rt.startAsyncRunOn(queuedRun, "/work", &AgentConfig{Name: "scout"}, "queued", "")
	waitState(t, queuedRun, stateComplete)
	hQueued := rt.handoffForRun(queuedRun)
	waitHandoffPhase(t, rt, hQueued, handoffQueued)

	runningRun := rt.fleet.beginRun("single", "scout", "running", "/work")
	rt.startAsyncRunOn(runningRun, "/work", &AgentConfig{Name: "scout"}, "running", "")
	waitState(t, runningRun, stateRunning)
	hRunning := rt.handoffForRun(runningRun)

	rt.shutdown()
	for _, tc := range []struct {
		name string
		h    *completionHandoff
	}{{"sent", hSent}, {"queued", hQueued}, {"running", hRunning}} {
		if reason := waitHandoffClosed(t, rt, tc.h); reason != handoffClosedGeneration {
			t.Fatalf("%s close reason = %s, want generation_closed", tc.name, reason)
		}
	}
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 3 || closes != 3 {
		t.Fatalf("after shutdown: active=%d acquires=%d closes=%d, want 0,3,3", active, acquires, closes)
	}
	if timer := sched.last(); timer != nil {
		if _, stopped := timer.state(); !stopped {
			t.Fatal("shutdown left fallback timer armed")
		}
		timer.invoke()
	}
	rt.completions.flush() // reset epoch: must not send any queued old notice
	mu.Lock()
	gotSends := sends
	mu.Unlock()
	if gotSends != 1 {
		t.Fatalf("shutdown/flush sent %d notices, want only the pre-shutdown sent one", gotSends)
	}
	close(block)
	waitState(t, runningRun, stateStopped)
	if active, acquires, closes, _, _ := ctrl.snapshot(); active != 0 || acquires != 3 || closes != 3 {
		t.Fatalf("post-shutdown settle changed counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
}

func TestHandoffResumeAcquiresBeforeChildRestart(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, _ := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	notices := make(chan handoffNoticeCall, 4)
	rt.completions.reset(func(content string, display bool) error {
		notices <- handoffNoticeCall{content, display}
		return nil
	})
	rt.setChildSessionDir(tmp(t))
	started := make(chan string, 2)
	releaseFirst := make(chan struct{})
	calls := 0
	useChildRunner(rt, func(done <-chan struct{}, req childRequest) (childResult, error) {
		calls++
		if calls == 1 {
			ctrl.record("first-start")
			started <- "first"
			select {
			case <-releaseFirst:
				return childResult{Stdout: "first"}, nil
			case <-done:
				return childResult{}, errCancelled
			}
		}
		if active, acquires, closes := ctrl.count(); active != 1 || acquires != 2 || closes != 1 {
			t.Errorf("resumed child start: active=%d acquires=%d closes=%d, want one acquired lease first", active, acquires, closes)
		}
		ctrl.record("resume-start")
		started <- "resume"
		return childResult{Stdout: "resumed"}, nil
	})
	run := rt.fleet.beginRun("single", "scout", "first", tmp(t))
	rt.startAsyncRunOn(run, run.cwd, &AgentConfig{Name: "scout"}, "first", "")
	if key := <-started; key != "first" {
		t.Fatalf("started %q, want first", key)
	}
	run.terminate(statePaused)
	waitState(t, run, statePaused)
	hFirst := rt.handoffForRun(run)
	// The paused notice was sent immediately and waits for the parent turn.
	call := waitNotice(t, notices)
	if !strings.Contains(call.content, "Background task paused: **scout**") {
		t.Fatalf("paused notice = %q", call.content)
	}
	if active, acquires, closes := ctrl.count(); active != 1 || acquires != 1 || closes != 0 {
		t.Fatalf("before parent handoff: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, hFirst); reason != handoffClosedParentStarted {
		t.Fatalf("first close reason = %s", reason)
	}
	rt.parentAgentSettled()

	resumed := rt.resumeRun(run, "again", 0, 0, run.cwd)
	if key := <-started; key != "resume" {
		t.Fatalf("started %q, want resume", key)
	}
	waitState(t, resumed, stateComplete)
	hResumed := rt.handoffForRun(resumed)
	waitHandoffPhase(t, rt, hResumed, handoffQueued)
	rt.completions.flush()
	waitNotice(t, notices)
	if active, acquires, closes := ctrl.count(); active != 1 || acquires != 2 || closes != 1 {
		t.Fatalf("after resume notice: active=%d acquires=%d closes=%d, want 1,2,1", active, acquires, closes)
	}
	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, hResumed); reason != handoffClosedParentStarted {
		t.Fatalf("resume close reason = %s", reason)
	}
	rt.parentAgentSettled()
	if active, acquires, closes := ctrl.count(); active != 0 || acquires != 2 || closes != 2 {
		t.Fatalf("final counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	_, _, _, logs, _ := ctrl.snapshot()
	acquireFirst := indexOfPrefix(logs, "acquire:workers:")
	acquireSecond := -1
	seenAcquire := false
	for i, event := range logs {
		if strings.HasPrefix(event, "acquire:workers:") {
			if !seenAcquire {
				seenAcquire = true
			} else {
				acquireSecond = i
				break
			}
		}
	}
	resumeStart := indexOfEvent(logs, "resume-start")
	if acquireFirst < 0 || acquireSecond < 0 || resumeStart < 0 || acquireSecond > resumeStart {
		t.Fatalf("resume hold order = %v, want second acquire before resume-start", logs)
	}
}

func TestHandoffQueuedSteerAndFollowUpDoNotReleasePrematurely(t *testing.T) {
	ctrl := newFakeActivityController()
	rt, _ := newHandoffRuntime(t, ctrl)
	rt.completions.setBatchWindow(time.Hour, time.Hour)
	notices := make(chan handoffNoticeCall, 4)
	rt.completions.reset(func(content string, display bool) error {
		notices <- handoffNoticeCall{content, display}
		return nil
	})
	rt.setChildSessionDir(tmp(t))
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseSecond := make(chan struct{})
	calls := 0
	useChildRunner(rt, func(done <-chan struct{}, req childRequest) (childResult, error) {
		calls++
		if calls == 1 {
			close(firstStarted)
			<-releaseFirst
			return childResult{Stdout: "first"}, nil
		}
		close(secondStarted)
		<-releaseSecond
		return childResult{Stdout: "follow"}, nil
	})
	run := rt.fleet.beginRun("single", "scout", "first", "/work")
	rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "first", "")
	<-firstStarted
	h := rt.handoffForRun(run)
	if h == nil {
		t.Fatal("detached run has no handoff")
	}
	if _, err := steerMessage(run, "follow up", "follow_up"); err != nil {
		t.Fatalf("queue follow-up: %v", err)
	}
	close(releaseFirst)
	<-secondStarted // the queued follow-up turn is now running in the same run
	// The turn boundary must not deliver or release the run's handoff.
	if phase, _ := rt.handoffSnapshot(h); phase != handoffRunning {
		t.Fatalf("phase between queued turn and its start = %s, want running", phase)
	}
	if active, acquires, closes := ctrl.count(); active != 1 || acquires != 1 || closes != 0 {
		t.Fatalf("between turns: active=%d acquires=%d closes=%d, want 1,1,0", active, acquires, closes)
	}
	close(releaseSecond)
	waitState(t, run, stateComplete)
	waitHandoffPhase(t, rt, h, handoffQueued)
	rt.completions.flush()
	call := waitNotice(t, notices)
	if !strings.Contains(call.content, "Detached foreground task completed: **scout** (steer reply)") {
		t.Fatalf("follow-up notice = %q", call.content)
	}
	if active, _, closes := ctrl.count(); active != 1 || closes != 0 {
		t.Fatalf("before parent start: active=%d closes=%d", active, closes)
	}
	rt.parentAgentStart()
	if reason := waitHandoffClosed(t, rt, h); reason != handoffClosedParentStarted {
		t.Fatalf("close reason = %s", reason)
	}
	if active, acquires, closes := ctrl.count(); active != 0 || acquires != 1 || closes != 1 {
		t.Fatalf("final counts: active=%d acquires=%d closes=%d", active, acquires, closes)
	}
	// The notice is the follow-up answer, proving the second turn ran before release.
	if !reflect.DeepEqual(calls, 2) {
		t.Fatalf("child calls = %d, want 2", calls)
	}
}
