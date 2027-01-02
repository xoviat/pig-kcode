package pwr

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/pwr/internal/awake"
)

// fakePlatform records the engine's platform calls for the pwr controller
// tests; no OS keep-awake call is made.
type fakePlatform struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakePlatform) platform() awake.Platform {
	return awake.Platform{
		Name:    "fake",
		Display: true,
		Probe:   func() error { return nil },
		Acquire: func(display bool) (func() error, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			what := "system"
			if display {
				what = "display"
			}
			f.calls = append(f.calls, "acquire:"+what)
			return func() error {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.calls = append(f.calls, "release")
				return nil
			}, nil
		},
	}
}

func (f *fakePlatform) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func waitForPlatform(t *testing.T, f *fakePlatform, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(f.snapshot()) >= n {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d platform calls, got %v", n, f.snapshot())
}

func settlePlatform() { time.Sleep(30 * time.Millisecond) }

func newFakeEngine(t *testing.T) (*fakePlatform, *awake.Engine) {
	t.Helper()
	f := &fakePlatform{}
	engine := awake.NewWithPlatform(nil, f.platform())
	t.Cleanup(engine.Stop)
	if err := engine.Start(); err != nil {
		t.Fatalf("engine.Start: %v", err)
	}
	return f, engine
}

func enabledSettings() awake.Settings { return awake.Settings{Enabled: true} }

func workerActive(w *WorkerWake) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sess == nil {
		return 0
	}
	return w.sess.active
}

// TestWorkerWakeReplacementClearsOldHoldsAndIsolatesNewSession is the direct
// pwr replacement contract: the old session's run, task and worker reasons
// are released before the new session is installed, stale releases from the
// old session cannot touch the new one, and new worker acquisitions/releases
// keep their own active count.
func TestWorkerWakeReplacementClearsOldHoldsAndIsolatesNewSession(t *testing.T) {
	f, engine := newFakeEngine(t)
	wake := &WorkerWake{}
	settings := func() awake.Settings { return enabledSettings() }

	oldReasons := awake.NewReasons(engine, nil)
	wake.replaceSession(nil, oldReasons, settings)
	oldReasons.Set(awake.ReasonRun, true, false)
	oldReasons.Set(awake.ReasonTasks, true, false)
	oldWorkerRelease := wake.AcquireWorker()
	waitForPlatform(t, f, 1)
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("initial calls = %v, want %v", got, want)
	}
	if !oldReasons.Held() {
		t.Fatal("old session not held before replacement")
	}
	if active := workerActive(wake); active != 1 {
		t.Fatalf("old worker active = %d, want 1", active)
	}

	// A replacement session_start installs fresh reasons while the old
	// session still holds run, tasks and a worker.
	newReasons := awake.NewReasons(engine, nil)
	wake.replaceSession(oldReasons, newReasons, settings)
	waitForPlatform(t, f, 2)
	if oldReasons.Held() {
		t.Fatal("old replacement reasons still held")
	}
	if newReasons.Held() {
		t.Fatal("new replacement reasons unexpectedly held")
	}
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after replacement = %v, want old hold released %v", got, want)
	}

	// A stale release from the old session is a no-op and cannot release or
	// decrement anything in the new session.
	oldWorkerRelease()
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale release changed platform calls: %v", got)
	}

	first := wake.AcquireWorker()
	waitForPlatform(t, f, 3)
	if !newReasons.Held() {
		t.Fatal("new session worker hold not acquired")
	}
	if active := workerActive(wake); active != 1 {
		t.Fatalf("new worker active = %d, want 1", active)
	}

	// The same stale release arriving after the new acquisition still cannot
	// drop the new session's active count or its reason.
	oldWorkerRelease()
	settlePlatform()
	if active := workerActive(wake); active != 1 {
		t.Fatalf("stale release changed new active count to %d", active)
	}
	if !newReasons.Held() {
		t.Fatal("stale release dropped the new session's hold")
	}
	if got, want := f.snapshot(), []string{"acquire:system", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after new acquire = %v, want %v", got, want)
	}

	second := wake.AcquireWorker()
	settlePlatform()
	if active := workerActive(wake); active != 2 {
		t.Fatalf("two new workers active = %d, want 2", active)
	}
	first()
	if active := workerActive(wake); active != 1 {
		t.Fatalf("one worker release active = %d, want 1", active)
	}
	settlePlatform() // still held; no platform release while a worker remains
	if got, want := f.snapshot(), []string{"acquire:system", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after first new release = %v, want %v", got, want)
	}
	second()
	if active := workerActive(wake); active != 0 {
		t.Fatalf("all workers released active = %d, want 0", active)
	}
	if !newReasons.Held() {
		t.Fatal("new session lost the release grace before handoff")
	}

	// Root shutdown clears immediately (no grace).
	newReasons.Clear()
	waitForPlatform(t, f, 4)
	if want := []string{"acquire:system", "release", "acquire:system", "release"}; !reflect.DeepEqual(f.snapshot(), want) {
		t.Fatalf("calls after immediate clear = %v, want %v", f.snapshot(), want)
	}
}

// TestWorkerWakeConcurrentActiveCounts proves concurrent worker
// acquisitions/releases stay balanced and only the first acquire / last
// release touch the shared reason.
func TestWorkerWakeConcurrentActiveCounts(t *testing.T) {
	f, engine := newFakeEngine(t)
	wake := &WorkerWake{}
	reasons := awake.NewReasons(engine, nil)
	wake.replaceSession(nil, reasons, func() awake.Settings { return enabledSettings() })

	const n = 32
	releases := make([]func(), n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			releases[i] = wake.AcquireWorker()
		}(i)
	}
	wg.Wait()
	waitForPlatform(t, f, 1)
	if active := workerActive(wake); active != n {
		t.Fatalf("active workers = %d, want %d", active, n)
	}
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent acquire calls = %v, want %v", got, want)
	}

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			releases[i]()
		}(i)
	}
	wg.Wait()
	if active := workerActive(wake); active != 0 {
		t.Fatalf("active workers after release = %d, want 0", active)
	}
	if !reasons.Held() {
		t.Fatal("last concurrent release skipped the release grace")
	}
	settlePlatform() // grace still pending: no release yet
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after concurrent release = %v, want %v", got, want)
	}
	reasons.Clear()
	waitForPlatform(t, f, 2)
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after clear = %v, want %v", got, want)
	}
}

func TestWorkerWakeDisabledSessionIsNoOp(t *testing.T) {
	f, engine := newFakeEngine(t)
	wake := &WorkerWake{}
	reasons := awake.NewReasons(engine, nil)
	wake.replaceSession(nil, reasons, func() awake.Settings { return awake.Settings{Enabled: false} })
	release := wake.AcquireWorker()
	release()
	settlePlatform()
	if active := workerActive(wake); active != 0 {
		t.Fatalf("disabled session active = %d, want 0", active)
	}
	if reasons.Held() {
		t.Fatal("disabled session held the machine")
	}
	if got := f.snapshot(); len(got) != 0 {
		t.Fatalf("disabled session platform calls = %v, want none", got)
	}
}
