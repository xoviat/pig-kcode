package awake

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

// manualTimer is a deterministic timer controlled by a test: Stop marks it
// stopped; fire runs it only if it was not stopped; invoke runs its callback
// anyway, simulating a callback that was already in flight when the window
// was cancelled.
type manualTimer struct {
	mu      sync.Mutex
	d       time.Duration
	fn      func()
	stopped bool
}

func (t *manualTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	was := !t.stopped
	t.stopped = true
	return was
}

func (t *manualTimer) fire() {
	t.mu.Lock()
	stopped, fn := t.stopped, t.fn
	t.mu.Unlock()
	if !stopped {
		fn()
	}
}

func (t *manualTimer) invoke() {
	t.mu.Lock()
	fn := t.fn
	t.mu.Unlock()
	fn()
}

type manualScheduler struct {
	mu     sync.Mutex
	timers []*manualTimer
}

func (s *manualScheduler) after(d time.Duration, f func()) timer {
	t := &manualTimer{d: d, fn: f}
	s.mu.Lock()
	s.timers = append(s.timers, t)
	s.mu.Unlock()
	return t
}

func (s *manualScheduler) last() *manualTimer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.timers) == 0 {
		return nil
	}
	return s.timers[len(s.timers)-1]
}

func (s *manualScheduler) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.timers)
}

// states records every status report the coordinator emits. The report can
// arrive from a timer callback goroutine, so the recorder locks like any
// other shared state.
type states struct {
	mu   sync.Mutex
	held []bool
}

func (s *states) onChange(held bool) {
	s.mu.Lock()
	s.held = append(s.held, held)
	s.mu.Unlock()
}

func (s *states) reports() []bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]bool(nil), s.held...)
}

func newTestCoordinator(t *testing.T, display bool) (*fake, *Engine, *states, *manualScheduler, *Coordinator) {
	t.Helper()
	backend := &fake{}
	engine := newEngine(nil, backend.platform(display))
	report := &states{}
	sched := &manualScheduler{}
	c := NewCoordinator(engine, 1, report.onChange)
	c.after = sched.after
	return backend, engine, report, sched, c
}

func waitPlatformCalls(t *testing.T, backend *fake, n int) {
	t.Helper()
	waitFor(t, "platform calls", func() bool { return len(backend.snapshot()) >= n })
}

// TestCoordinatorMultipleKindsAndOwnersCloseIndependently proves every
// acquisition is distinct and closing one lease never releases another, even
// when two leases share a kind and owner string.
func TestCoordinatorMultipleKindsAndOwnersCloseIndependently(t *testing.T) {
	backend, _, report, _, c := newTestCoordinator(t, true)

	run := c.Acquire(ActivityRun, "agent", false)
	task := c.Acquire(ActivityTasks, "shell", false)
	workerA := c.Acquire(ActivityWorkers, "same-owner", false)
	workerB := c.Acquire(ActivityWorkers, "same-owner", false)
	if run == task || run == workerA || workerA == workerB {
		t.Fatal("Acquire returned the same lease twice")
	}
	if run.owner != "agent" || run.kind != ActivityRun || run.display {
		t.Fatalf("lease metadata = %+v", run)
	}
	waitPlatformCalls(t, backend, 1)
	counts := c.Counts()
	if counts[ActivityRun] != 1 || counts[ActivityTasks] != 1 || counts[ActivityWorkers] != 2 {
		t.Fatalf("counts = %v", counts)
	}
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}

	run.Close()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("closing run released another lease: %v", got)
	}
	counts = c.Counts()
	if counts[ActivityRun] != 0 || counts[ActivityWorkers] != 2 {
		t.Fatalf("counts after run close = %v", counts)
	}

	task.Close()
	workerA.Close()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("closing task/worker A released worker B: %v", got)
	}
	if !c.Held() {
		t.Fatal("Held() = false while worker B remains")
	}
	if want := []bool{true}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("status reports = %v, want %v", report.reports(), want)
	}
	workerB.Close()
	settle()
	if !c.Held() {
		t.Fatal("Held() = false during the release grace")
	}
}

// TestCoordinatorDuplicateAndConcurrentClose proves duplicate and concurrent
// closes of a lease have no additional effect and only the last live lease
// of a generation arms one grace window.
func TestCoordinatorDuplicateAndConcurrentClose(t *testing.T) {
	backend, _, _, sched, c := newTestCoordinator(t, true)
	reports := &states{}
	c.onChange = reports.onChange

	const n = 32
	leases := make([]*Lease, n)
	for i := range leases {
		leases[i] = c.Acquire(ActivityWorkers, "worker", false)
	}
	waitPlatformCalls(t, backend, 1)

	shared := c.Acquire(ActivityRun, "agent", false)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			shared.Close()
		}()
	}
	wg.Wait()
	if counts := c.Counts(); counts[ActivityRun] != 0 || counts[ActivityWorkers] != n {
		t.Fatalf("counts after duplicate close = %v", counts)
	}

	for i := range leases {
		wg.Add(1)
		go func(l *Lease) {
			defer wg.Done()
			l.Close()
			l.Close()
		}(leases[i])
	}
	wg.Wait()
	if counts := c.Counts(); len(counts) != 0 {
		t.Fatalf("counts after concurrent close = %v", counts)
	}
	if !c.Held() {
		t.Fatal("Held() = false during grace after last close")
	}
	if got := sched.count(); got != 1 {
		t.Fatalf("armed %d grace timers, want exactly 1", got)
	}
	sched.last().fire()
	waitPlatformCalls(t, backend, 2)
	if got, want := backend.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(reports.reports(), want) {
		t.Fatalf("status reports = %v, want %v", reports.reports(), want)
	}
}

// TestCoordinatorRunWorkerRunTransitionsHaveNoGap exercises the handoff
// pattern: run -> worker -> run -> release. No lease closes the engine hold
// while another is about to take over inside the grace window.
func TestCoordinatorRunWorkerRunTransitionsHaveNoGap(t *testing.T) {
	backend, _, report, sched, c := newTestCoordinator(t, true)
	c.releaseDelay = 30 * time.Second

	run := c.Acquire(ActivityRun, "agent", false)
	waitPlatformCalls(t, backend, 1)
	run.Close() // grace window opens
	if timer := sched.last(); timer == nil || timer.d != 30*time.Second {
		t.Fatalf("grace timer = %+v, want 30s", timer)
	}
	grace1 := sched.last()

	worker := c.Acquire(ActivityWorkers, "worker", false)
	if got := sched.count(); got != 1 {
		t.Fatalf("worker acquire armed another timer: %d", got)
	}
	grace1.invoke() // a stale callback already in flight cannot release
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls across run->worker = %v, want no gap %v", got, want)
	}

	worker.Close()
	grace2 := sched.last()
	if grace2 == nil || grace2 == grace1 {
		t.Fatal("worker close did not arm a fresh grace timer")
	}
	grace1.invoke() // the old cancelled callback remains stale
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale timer released the hold: %v", got)
	}

	runner := c.Acquire(ActivityRun, "agent", false)
	grace2.invoke()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls across worker->run = %v, want no gap %v", got, want)
	}
	runner.Close()
	if !c.Held() {
		t.Fatal("Held() = false during grace")
	}
	sched.last().fire()
	waitPlatformCalls(t, backend, 2)
	if got, want := backend.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("status reports = %v, want %v", report.reports(), want)
	}
}

// TestCoordinatorDisplayFollowsLiveLeases proves the combined display flag
// is the OR of live leases and re-arms when the effective flag changes,
// without flickering the status line.
func TestCoordinatorDisplayFollowsLiveLeases(t *testing.T) {
	backend, _, report, _, c := newTestCoordinator(t, true)

	run := c.Acquire(ActivityRun, "agent", false)
	waitPlatformCalls(t, backend, 1)
	tasks := c.Acquire(ActivityTasks, "shell", true)
	waitPlatformCalls(t, backend, 3)
	if want := []string{"acquire:system", "release", "acquire:display"}; !reflect.DeepEqual(backend.snapshot(), want) {
		t.Fatalf("calls = %v, want %v", backend.snapshot(), want)
	}

	worker := c.Acquire(ActivityWorkers, "worker", false)
	settle() // display already on; no rearm
	if got := len(backend.snapshot()); got != 3 {
		t.Fatalf("display rearmed for an already-display hold: %v", backend.snapshot())
	}

	tasks.Close() // display remains via? no: run and worker only ask system
	waitPlatformCalls(t, backend, 5)
	if want := []string{"acquire:system", "release", "acquire:display", "release", "acquire:system"}; !reflect.DeepEqual(backend.snapshot(), want) {
		t.Fatalf("calls after display lease close = %v, want %v", backend.snapshot(), want)
	}
	if want := []bool{true}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("status reports = %v, want one uninterrupted hold %v", report.reports(), want)
	}

	// A second display lease keeps display on when the first closes.
	displayWorker := c.Acquire(ActivityWorkers, "display-worker", true)
	waitPlatformCalls(t, backend, 7)
	run.Close()
	worker.Close()
	worker.Close()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system", "release", "acquire:display", "release", "acquire:system", "release", "acquire:display"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls while display worker remains = %v, want %v", got, want)
	}
	displayWorker.Close()
}

// TestCoordinatorCloseReleasesImmediatelyAndInvalidatesGeneration covers
// replacement and shutdown: closing a coordinator with live leases releases
// immediately (no grace), clears status, and leaves every old lease a no-op
// that cannot release or retain a newer generation's hold.
func TestCoordinatorCloseReleasesImmediatelyAndInvalidatesGeneration(t *testing.T) {
	backend, engine, report, sched, old := newTestCoordinator(t, true)
	old.releaseDelay = 30 * time.Second

	oldRun := old.Acquire(ActivityRun, "agent", false)
	oldTasks := old.Acquire(ActivityTasks, "shell", false)
	oldWorker := old.Acquire(ActivityWorkers, "worker", false)
	waitPlatformCalls(t, backend, 1)

	newReport := &states{}
	old.Close()
	waitPlatformCalls(t, backend, 2)
	if old.Held() {
		t.Fatal("old coordinator still held after Close")
	}
	if got := len(old.Counts()); got != 0 {
		t.Fatalf("old coordinator counts after Close = %v", old.Counts())
	}
	if want := []bool{true, false}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("old status reports = %v, want %v", report.reports(), want)
	}

	// Old-generation closes after replacement are no-ops.
	oldRun.Close()
	oldTasks.Close()
	oldWorker.Close()
	old.Close()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale closes changed platform calls: %v", got)
	}

	// New generation acquires on the shared engine and keeps its hold across
	// stale closes and stale old timers.
	next := NewCoordinator(engine, 2, newReport.onChange)
	next.after = sched.after
	next.releaseDelay = 30 * time.Second
	if next.Generation() != 2 || old.Generation() != 1 {
		t.Fatalf("generations = old %d new %d", old.Generation(), next.Generation())
	}
	nextWorker := next.Acquire(ActivityWorkers, "worker", false)
	waitPlatformCalls(t, backend, 3)
	if !next.Held() || next.Counts()[ActivityWorkers] != 1 {
		t.Fatalf("new coordinator not holding: held=%v counts=%v", next.Held(), next.Counts())
	}
	oldRun.Close()
	oldWorker.Close()
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale closes touched new generation: %v", got)
	}
	if want := []bool{true}; !reflect.DeepEqual(newReport.reports(), want) {
		t.Fatalf("new status reports = %v, want %v", newReport.reports(), want)
	}

	// Close during a pending grace window releases immediately and cancels it.
	nextWorker.Close()
	if !next.Held() {
		t.Fatal("new coordinator lost grace before last-lease grace elapsed")
	}
	grace := sched.last()
	next.Close()
	waitPlatformCalls(t, backend, 4)
	if got, want := backend.snapshot(), []string{"acquire:system", "release", "acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after new close = %v, want %v", got, want)
	}
	grace.invoke() // stale grace callback after Close
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system", "release", "acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale timer after Close changed calls: %v", got)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(newReport.reports(), want) {
		t.Fatalf("status reports across replacement = %v, want %v", newReport.reports(), want)
	}

	// A closed coordinator accepts no new leases.
	if lease := next.Acquire(ActivityRun, "agent", false); lease != nil {
		t.Fatalf("closed coordinator returned lease %+v", lease)
	}
}

// TestCoordinatorGraceCancelAndExpiry covers grace cancellation by a lease
// returning during the window and the untouched window expiring once.
func TestCoordinatorGraceCancelAndExpiry(t *testing.T) {
	backend, _, report, sched, c := newTestCoordinator(t, true)
	c.releaseDelay = 200 * time.Millisecond

	tasks := c.Acquire(ActivityTasks, "shell", false)
	waitPlatformCalls(t, backend, 1)
	tasks.Close()
	timer := sched.last()
	if timer == nil || timer.d != 200*time.Millisecond {
		t.Fatalf("grace timer = %+v, want 200ms", timer)
	}
	if !c.Held() {
		t.Fatal("Held() = false during grace")
	}
	if want := []bool{true}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("status reports = %v, want %v", report.reports(), want)
	}

	run := c.Acquire(ActivityRun, "agent", false)
	timer.invoke() // stale callback for the cancelled window
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after cancelled window = %v, want %v", got, want)
	}
	if !c.Held() {
		t.Fatal("Held() = false after cancelled window")
	}

	run.Close()
	fresh := sched.last()
	if fresh == timer {
		t.Fatal("settling again reused the cancelled timer")
	}
	fresh.fire()
	waitPlatformCalls(t, backend, 2)
	if got, want := backend.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(report.reports(), want) {
		t.Fatalf("status reports = %v, want %v", report.reports(), want)
	}
	fresh.invoke() // firing the same window twice has no extra effect
	settle()
	if got, want := backend.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after duplicate expiry = %v, want %v", got, want)
	}
}

// TestCoordinatorFailSoftWithoutBackend: a host with no keep-awake backend
// never reports a hold and never calls into the platform.
func TestCoordinatorFailSoftWithoutBackend(t *testing.T) {
	backend := &fake{probeErr: errors.New("no backend here")}
	engine := newEngine(nil, backend.platform(true))
	report := &states{}
	sched := &manualScheduler{}
	c := NewCoordinator(engine, 1, report.onChange)
	c.after = sched.after

	run := c.Acquire(ActivityRun, "agent", false)
	tasks := c.Acquire(ActivityTasks, "shell", true)
	settle()
	if c.Held() {
		t.Fatal("Held() = true with no backend")
	}
	if got := backend.snapshot(); len(got) != 0 {
		t.Fatalf("platform calls = %v, want none", got)
	}
	run.Close()
	tasks.Close()
	settle()
	if got := sched.count(); got != 0 {
		t.Fatalf("armed %d grace timers with no backend, want none", got)
	}
	if len(report.reports()) != 0 {
		t.Fatalf("status reports = %v, want none", report.reports())
	}
	c.Close()
	settle()
	if got := backend.snapshot(); len(got) != 0 {
		t.Fatalf("platform calls after Close = %v, want none", got)
	}
}

// TestCoordinatorDefaultGraceIsThirtySeconds pins the production window.
func TestCoordinatorDefaultGraceIsThirtySeconds(t *testing.T) {
	c := NewCoordinator(&Engine{}, 1, nil)
	if c.releaseDelay != 30*time.Second {
		t.Fatalf("release delay = %v, want 30s", c.releaseDelay)
	}
}

// TestCoordinatorAcquireAfterCloseIsRefused proves root shutdown or a
// replaced coordinator cannot retain a late acquisition.
func TestCoordinatorAcquireAfterCloseIsRefused(t *testing.T) {
	backend, _, _, _, c := newTestCoordinator(t, true)
	c.Close()
	if lease := c.Acquire(ActivityRun, "agent", false); lease != nil {
		t.Fatalf("Acquire after Close = %+v, want nil", lease)
	}
	settle()
	if got := backend.snapshot(); len(got) != 0 {
		t.Fatalf("platform calls after Close = %v, want none", got)
	}
}

// TestCoordinatorMultipleKindsCounts exposes diagnostic counts while leases
// are live and after they close.
func TestCoordinatorMultipleKindsCounts(t *testing.T) {
	_, _, _, _, c := newTestCoordinator(t, false)
	run := c.Acquire(ActivityRun, "agent", false)
	a := c.Acquire(ActivityWorkers, "run-1", false)
	b := c.Acquire(ActivityWorkers, "run-2", false)
	if got := c.Counts(); got[ActivityRun] != 1 || got[ActivityWorkers] != 2 || got[ActivityTasks] != 0 {
		t.Fatalf("counts = %v", got)
	}
	run.Close()
	a.Close()
	if got := c.Counts(); got[ActivityRun] != 0 || got[ActivityWorkers] != 1 {
		t.Fatalf("counts after closes = %v", got)
	}
	b.Close()
	if got := c.Counts(); len(got) != 0 {
		t.Fatalf("counts after all closes = %v", got)
	}
}
