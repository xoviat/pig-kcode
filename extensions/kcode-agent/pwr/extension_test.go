package pwr

import (
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/pwr/internal/awake"
)

// fakePlatform records the engine's platform calls for the pwr controller
// tests; no OS keep-awake call is made.
type fakePlatform struct {
	mu       sync.Mutex
	calls    []string
	probeErr error
}

func (f *fakePlatform) platform() awake.Platform {
	return awake.Platform{
		Name:    "fake",
		Display: true,
		Probe:   func() error { return f.probeErr },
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
	return newFakeEngineWithProbeErr(t, nil)
}

func newFakeEngineWithProbeErr(t *testing.T, probeErr error) (*fakePlatform, *awake.Engine) {
	t.Helper()
	f := &fakePlatform{probeErr: probeErr}
	engine := awake.NewWithPlatform(nil, f.platform())
	t.Cleanup(engine.Stop)
	if probeErr == nil {
		if err := engine.Start(); err != nil {
			t.Fatalf("engine.Start: %v", err)
		}
	}
	return f, engine
}

// recordingHost is the session host slice pwr's real lifecycle methods use
// in these tests: settings, status reports and warnings are captured without
// an SDK host.
type recordingHost struct {
	mu        sync.Mutex
	settings  awake.Settings
	held      []bool
	notices   []string
	sessionID string
}

func newRecordingHost(settings awake.Settings) *recordingHost {
	return &recordingHost{settings: settings}
}

func (h *recordingHost) host() sessionHost {
	return sessionHost{
		settings: func() awake.Settings {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.settings
		},
		onHeld: func(held bool) {
			h.mu.Lock()
			h.held = append(h.held, held)
			h.mu.Unlock()
		},
		notify: func(message, level string) {
			h.mu.Lock()
			h.notices = append(h.notices, level+": "+message)
			h.mu.Unlock()
		},
		sessionID: func() string {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.sessionID
		},
	}
}

func (h *recordingHost) setSettings(settings awake.Settings) {
	h.mu.Lock()
	h.settings = settings
	h.mu.Unlock()
}

func (h *recordingHost) statusReports() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]bool(nil), h.held...)
}

func (h *recordingHost) warnings() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.notices...)
}

func startTestRuntime(t *testing.T, settings awake.Settings) (*runtime, *recordingHost, *fakePlatform) {
	t.Helper()
	f, engine := newFakeEngine(t)
	rt := newRuntime(engine)
	host := newRecordingHost(settings)
	rt.startSession(host.host())
	t.Cleanup(func() { rt.stopSession(host.host()) })
	return rt, host, f
}

func currentSession(rt *runtime) *activitySession {
	rt.controller.mu.Lock()
	defer rt.controller.mu.Unlock()
	return rt.controller.sess
}

func enabledSettings() awake.Settings { return awake.Settings{Enabled: true} }

// TestControllerRunTaskAndWorkerLeasesShareOneCoordinator drives the real
// pwr lifecycle: run events, the kcode-shell task source and a worker lease
// from the composed extension all acquire into the same coordinator for the
// current session generation, and closing one never releases another.
func TestControllerRunTaskAndWorkerLeasesShareOneCoordinator(t *testing.T) {
	rt, host, f := startTestRuntime(t, enabledSettings())

	rt.agentStart()
	waitForPlatform(t, f, 1)
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("initial calls = %v, want %v", got, want)
	}
	counts := rt.controller.Counts()
	if counts[ActivityRun] != 1 {
		t.Fatalf("run counts = %v, want 1", counts)
	}
	rt.agentStart() // repeated starts retain one lease
	if counts := rt.controller.Counts(); counts[ActivityRun] != 1 {
		t.Fatalf("repeated agent_start leaked a lease: %v", counts)
	}
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after repeated start = %v, want %v", got, want)
	}

	session := currentSession(rt)
	session.setTasks(true)
	session.setTasks(true) // repeated busy state retains one task lease
	counts = rt.controller.Counts()
	if counts[ActivityRun] != 1 || counts[ActivityTasks] != 1 {
		t.Fatalf("counts after task source = %v", counts)
	}

	worker := rt.controller.Acquire(ActivityWorkers, "worker-1", true)
	counts = rt.controller.Counts()
	if counts[ActivityWorkers] != 1 {
		t.Fatalf("counts after worker acquisition = %v", counts)
	}
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("worker acquisition changed the already-held system hold: %v", got)
	}

	// Closing sources one at a time keeps the shared hold through each other.
	session.setTasks(false)
	settlePlatform()
	if counts := rt.controller.Counts(); counts[ActivityTasks] != 0 || counts[ActivityRun] != 1 || counts[ActivityWorkers] != 1 {
		t.Fatalf("counts after task close = %v", counts)
	}
	rt.agentSettled()
	settlePlatform()
	if counts := rt.controller.Counts(); counts[ActivityRun] != 0 || counts[ActivityWorkers] != 1 {
		t.Fatalf("counts after run settle = %v", counts)
	}
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("closing run/task released worker hold: %v", got)
	}

	worker.Close()
	worker.Close() // idempotent
	if !rt.controller.Held() {
		t.Fatal("controller lost the release grace after the last lease closed")
	}
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("grace released early: %v", got)
	}
	if want := []bool{true}; !reflect.DeepEqual(host.statusReports(), want) {
		t.Fatalf("status reports = %v, want %v", host.statusReports(), want)
	}

	// Shutdown releases immediately with no grace and clears status.
	rt.stopSession(host.host())
	waitForPlatform(t, f, 2)
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after shutdown = %v, want %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(host.statusReports(), want) {
		t.Fatalf("status reports after shutdown = %v, want %v", host.statusReports(), want)
	}
	if rt.controller.Held() {
		t.Fatal("controller still held after shutdown")
	}
}

// TestControllerReasonReturningDuringGraceCancelsRelease proves the grace is
// cancelled by a lease acquired inside the window with no release/reacquire.
func TestControllerReasonReturningDuringGraceCancelsRelease(t *testing.T) {
	rt, host, f := startTestRuntime(t, enabledSettings())
	rt.agentStart()
	waitForPlatform(t, f, 1)
	rt.agentSettled()
	if !rt.controller.Held() {
		t.Fatal("grace did not preserve the hold after agent_settled")
	}
	// A resume turn acquires the run lease inside the 30s grace window.
	rt.agentStart()
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls across grace cancellation = %v, want %v", got, want)
	}
	if want := []bool{true}; !reflect.DeepEqual(host.statusReports(), want) {
		t.Fatalf("status reports = %v, want one uninterrupted hold %v", host.statusReports(), want)
	}
	rt.stopSession(host.host())
	waitForPlatform(t, f, 2)
	if want := []bool{true, false}; !reflect.DeepEqual(host.statusReports(), want) {
		t.Fatalf("status reports after shutdown = %v, want %v", host.statusReports(), want)
	}
}

// TestControllerReplacementReleasesOldHoldsAndIsolatesNewSession drives the
// real controller through a replacement session_start with live run, task
// and worker leases: the old engine hold is released immediately, stale
// closes and old-generation task updates cannot affect the new session, and
// worker acquisition targets the current session.
func TestControllerReplacementReleasesOldHoldsAndIsolatesNewSession(t *testing.T) {
	rt, oldHost, f := startTestRuntime(t, enabledSettings())
	oldSession := currentSession(rt)

	rt.agentStart()
	oldSession.setTasks(true)
	oldWorker := rt.controller.Acquire(ActivityWorkers, "old-worker", true)
	oldRunLease := func() Lease {
		rt.controller.mu.Lock()
		defer rt.controller.mu.Unlock()
		return oldSession.runLease
	}()
	waitForPlatform(t, f, 1)
	if counts := rt.controller.Counts(); counts[ActivityRun] != 1 || counts[ActivityTasks] != 1 || counts[ActivityWorkers] != 1 {
		t.Fatalf("old counts = %v", counts)
	}
	if want := []bool{true}; !reflect.DeepEqual(oldHost.statusReports(), want) {
		t.Fatalf("old status reports = %v, want %v", oldHost.statusReports(), want)
	}

	newHost := newRecordingHost(enabledSettings())
	rt.startSession(newHost.host()) // in-place session replacement
	waitForPlatform(t, f, 2)
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after replacement = %v, want old hold released %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(oldHost.statusReports(), want) {
		t.Fatalf("old status reports after replacement = %v, want %v", oldHost.statusReports(), want)
	}
	if counts := rt.controller.Counts(); len(counts) != 0 {
		t.Fatalf("new generation inherited old counts: %v", counts)
	}

	// Old leases, old task updates and stale runs cannot touch the new session.
	oldWorker.Close()
	oldRunLease.Close()
	oldSession.setTasks(false)
	oldSession.setTasks(true)
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stale old-generation closes changed platform calls: %v", got)
	}
	if counts := rt.controller.Counts(); len(counts) != 0 {
		t.Fatalf("stale old-generation updates changed new counts: %v", counts)
	}

	// Worker acquisition targets the current session.
	newWorker := rt.controller.Acquire(ActivityWorkers, "new-worker", true)
	rt.agentStart()
	waitForPlatform(t, f, 3)
	if got, want := f.snapshot(), []string{"acquire:system", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls after new acquisitions = %v, want %v", got, want)
	}
	if want := []bool{true}; !reflect.DeepEqual(newHost.statusReports(), want) {
		t.Fatalf("new status reports = %v, want %v", newHost.statusReports(), want)
	}
	counts := rt.controller.Counts()
	if counts[ActivityRun] != 1 || counts[ActivityWorkers] != 1 || counts[ActivityTasks] != 0 {
		t.Fatalf("new counts = %v", counts)
	}

	// Old generations closes arriving after new acquisitions remain no-ops.
	oldWorker.Close()
	oldRunLease.Close()
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("late stale closes changed new generation: %v", got)
	}
	if counts := rt.controller.Counts(); counts[ActivityRun] != 1 || counts[ActivityWorkers] != 1 {
		t.Fatalf("late stale closes changed new counts: %v", counts)
	}

	newWorker.Close()
	rt.agentSettled()
	rt.stopSession(newHost.host())
	waitForPlatform(t, f, 4)
	if got, want := f.snapshot(), []string{"acquire:system", "release", "acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls at end = %v, want %v", got, want)
	}
	if want := []bool{true, false}; !reflect.DeepEqual(newHost.statusReports(), want) {
		t.Fatalf("new status reports after shutdown = %v, want %v", newHost.statusReports(), want)
	}
}

// TestControllerDisplaySettingAppliesToLeases proves the session display
// setting drives the effective display flag for worker leases as well as
// pwr's own sources, and a replacement picks up the new session's setting.
func TestControllerDisplaySettingAppliesToLeases(t *testing.T) {
	rt, host, f := startTestRuntime(t, awake.Settings{Enabled: true, Display: true})
	worker := rt.controller.Acquire(ActivityWorkers, "display-worker", true)
	waitForPlatform(t, f, 1)
	if got, want := f.snapshot(), []string{"acquire:display"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("display setting calls = %v, want %v", got, want)
	}
	if want := []bool{true}; !reflect.DeepEqual(host.statusReports(), want) {
		t.Fatalf("status reports = %v, want %v", host.statusReports(), want)
	}

	newHost := newRecordingHost(awake.Settings{Enabled: true, Display: false})
	rt.startSession(newHost.host())
	waitForPlatform(t, f, 2)
	worker.Close() // old lease stale after replacement
	newWorker := rt.controller.Acquire(ActivityWorkers, "system-worker", true)
	waitForPlatform(t, f, 3)
	if got, want := f.snapshot(), []string{"acquire:display", "release", "acquire:system"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("calls across display-setting replacement = %v, want %v", got, want)
	}
	newWorker.Close()
	rt.stopSession(newHost.host())
	waitForPlatform(t, f, 4)
}

// TestControllerDisabledAndUnsupportedFailSoft proves pwr disabled and an
// unsupported platform never hold the machine or break a caller.
func TestControllerDisabledAndUnsupportedFailSoft(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		rt, host, f := startTestRuntime(t, awake.Settings{Enabled: false, Display: true})
		rt.agentStart()
		worker := rt.controller.Acquire(ActivityWorkers, "worker", true)
		currentSession(rt).setTasks(true)
		settlePlatform()
		if got := f.snapshot(); len(got) != 0 {
			t.Fatalf("disabled platform calls = %v, want none", got)
		}
		if rt.controller.Held() {
			t.Fatal("disabled controller held the machine")
		}
		if counts := rt.controller.Counts(); len(counts) != 0 {
			t.Fatalf("disabled counts = %v, want none", counts)
		}
		worker.Close()
		rt.stopSession(host.host())
		settlePlatform()
		if got := f.snapshot(); len(got) != 0 {
			t.Fatalf("disabled shutdown platform calls = %v, want none", got)
		}
		if len(host.statusReports()) != 0 {
			t.Fatalf("disabled status reports = %v, want none", host.statusReports())
		}
	})

	t.Run("unsupported platform", func(t *testing.T) {
		f, engine := newFakeEngineWithProbeErr(t, errors.New("no backend here"))
		rt := newRuntime(engine)
		host := newRecordingHost(enabledSettings())
		rt.startSession(host.host())
		rt.agentStart()
		worker := rt.controller.Acquire(ActivityWorkers, "worker", true)
		currentSession(rt).setTasks(true)
		settlePlatform()
		if got := f.snapshot(); len(got) != 0 {
			t.Fatalf("unsupported platform calls = %v, want none", got)
		}
		if rt.controller.Held() {
			t.Fatal("unsupported platform held the machine")
		}
		warnings := host.warnings()
		if len(warnings) != 1 || !strings.Contains(warnings[0], "staying idle-safe") {
			t.Fatalf("warnings = %v, want one fail-soft warning", warnings)
		}
		worker.Close()
		rt.stopSession(host.host())
		settlePlatform()
		if got := f.snapshot(); len(got) != 0 {
			t.Fatalf("unsupported shutdown platform calls = %v, want none", got)
		}
	})
}

// TestControllerRootShutdownIsImmediateAndDoesNotRestart proves root
// shutdown releases immediately and acquisition after shutdown is refused;
// a later session_start cannot restart the terminally stopped engine.
func TestControllerRootShutdownIsImmediateAndDoesNotRestart(t *testing.T) {
	rt, host, f := startTestRuntime(t, enabledSettings())
	rt.agentStart()
	worker := rt.controller.Acquire(ActivityWorkers, "worker", true)
	waitForPlatform(t, f, 1)
	if !rt.controller.Held() {
		t.Fatal("not held before root shutdown")
	}

	rt.stopSession(host.host())
	waitForPlatform(t, f, 2)
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("root shutdown calls = %v, want %v", got, want)
	}
	if rt.controller.Held() {
		t.Fatal("still held after root shutdown")
	}
	worker.Close() // late worker release after shutdown is a no-op
	late := rt.controller.Acquire(ActivityWorkers, "late-worker", true)
	late.Close()
	rt.agentStart()
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("acquisition after shutdown changed platform calls: %v", got)
	}
	if counts := rt.controller.Counts(); len(counts) != 0 {
		t.Fatalf("acquisition after shutdown retained counts: %v", counts)
	}

	// A new session_start after terminal engine Stop is fail-soft, not a restart.
	nextHost := newRecordingHost(enabledSettings())
	rt.startSession(nextHost.host())
	rt.agentStart()
	waitForPlatform(t, f, 2)
	settlePlatform()
	if got, want := f.snapshot(), []string{"acquire:system", "release"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("engine restarted after terminal shutdown: %v", got)
	}
	if warnings := nextHost.warnings(); len(warnings) != 1 || !strings.Contains(warnings[0], "staying idle-safe") {
		t.Fatalf("post-shutdown start warnings = %v, want fail-soft warning", warnings)
	}
	rt.stopSession(nextHost.host())
}
