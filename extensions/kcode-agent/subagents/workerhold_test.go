package pi_subagents

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/provenance"
)

// fakeWorkerWake models the parent session's keep-awake controller. released
// tokens stop counting as active, but held stays true past the last release
// (the production 30-second grace) until the test simulates the triggered
// parent turn taking ReasonRun.
type fakeWorkerWake struct {
	mu       sync.Mutex
	active   int
	acquires int
	releases int
	held     bool
	log      []string
}

func newFakeWorkerWake() *fakeWorkerWake { return &fakeWorkerWake{} }

func (w *fakeWorkerWake) AcquireWorker() func() {
	w.mu.Lock()
	if w.active == 0 {
		w.log = append(w.log, "acquire")
	}
	w.active++
	w.acquires++
	w.held = true
	w.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			if w.active > 0 {
				w.active--
			}
			w.releases++
			w.log = append(w.log, "release")
			// held intentionally stays true: pwr's releaseGrace bridges the
			// completion debounce and the parent's triggered agent_start.
			w.mu.Unlock()
		})
	}
}

func (w *fakeWorkerWake) logEvent(event string) {
	w.mu.Lock()
	w.log = append(w.log, event)
	w.mu.Unlock()
}

func (w *fakeWorkerWake) isHeld() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.held
}

func (w *fakeWorkerWake) handoff() {
	w.mu.Lock()
	w.held = false
	w.mu.Unlock()
}

func (w *fakeWorkerWake) snapshot() (active, acquires, releases int, held bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active, w.acquires, w.releases, w.held
}

func (w *fakeWorkerWake) events() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.log...)
}

func waitWorkerCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func newWorkerTestRuntime(t *testing.T, wake WorkerWake) *subagentRuntime {
	t.Helper()
	rt := newSubagentRuntime()
	rt.wake = wake
	t.Cleanup(rt.shutdown)
	return rt
}

func setTestCompletionBatch(t *testing.T, debounce, maxWait time.Duration) {
	t.Helper()
	oldDebounce, oldMax := completionDebounce, completionMaxWait
	completionDebounce, completionMaxWait = debounce, maxWait
	t.Cleanup(func() { completionDebounce, completionMaxWait = oldDebounce, oldMax })
}

func TestWorkerHoldSpansChildLifecycleAndNoticeHandoff(t *testing.T) {
	wake := newFakeWorkerWake()
	rt := newWorkerTestRuntime(t, wake)
	setTestCompletionBatch(t, 20*time.Millisecond, 100*time.Millisecond)
	notices := make(chan string, 4)
	rt.completions.reset(func(content string, _ bool) error {
		if !wake.isHeld() {
			t.Errorf("completion send ran after the parent worker hold dropped")
		}
		wake.logEvent("send")
		notices <- content
		return nil
	})
	oldRunChild := runChild
	t.Cleanup(func() { runChild = oldRunChild })
	started := make(chan struct{})
	release := make(chan struct{})
	runChild = func(done <-chan struct{}, _ childRequest) (childResult, error) {
		wake.logEvent("child-start")
		if !wake.isHeld() {
			t.Errorf("child launched before the parent worker hold was acquired")
		}
		close(started)
		select {
		case <-release:
		case <-done:
			return childResult{}, errCancelled
		}
		if !wake.isHeld() {
			t.Errorf("parent worker hold dropped before the child settled")
		}
		wake.logEvent("child-end")
		return childResult{Stdout: "ok"}, nil
	}
	run := rt.fleet.beginRun("single", "scout", "t", "/work")
	rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	<-started
	close(release)
	waitState(t, run, stateComplete)
	select {
	case <-notices:
	case <-time.After(2 * time.Second):
		t.Fatal("completion notice was not sent")
	}
	waitWorkerCondition(t, "worker token release", func() bool {
		_, _, releases, _ := wake.snapshot()
		return releases == 1
	})
	if !wake.isHeld() {
		t.Fatal("parent hold dropped before the completion triggered the parent turn")
	}
	wake.handoff()
	if wake.isHeld() {
		t.Fatal("fake hold did not clear on handoff")
	}
	events := wake.events()
	indexOf := func(name string) int {
		for i, event := range events {
			if event == name {
				return i
			}
		}
		t.Fatalf("event %q missing from %v", name, events)
		return -1
	}
	if !(indexOf("acquire") < indexOf("child-start") &&
		indexOf("child-end") < indexOf("release") &&
		indexOf("release") < indexOf("send")) {
		t.Fatalf("worker hold order = %v, want acquire → child-start → child-end → release → send", events)
	}
}

func TestWorkerHoldsAreIndependentAndGroupedNotices(t *testing.T) {
	wake := newFakeWorkerWake()
	rt := newWorkerTestRuntime(t, wake)
	setTestCompletionBatch(t, 500*time.Millisecond, time.Second)
	var mu sync.Mutex
	var sent []string
	rt.completions.reset(func(content string, _ bool) error {
		if !wake.isHeld() {
			t.Errorf("grouped notice sent without the parent hold")
		}
		wake.logEvent("send")
		mu.Lock()
		sent = append(sent, content)
		mu.Unlock()
		return nil
	})
	oldRunChild := runChild
	t.Cleanup(func() { runChild = oldRunChild })
	started := make(chan string, 2)
	releases := map[string]chan struct{}{
		"one": make(chan struct{}),
		"two": make(chan struct{}),
	}
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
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
	}
	one := rt.fleet.beginRun("single", "scout", "one", "/work")
	two := rt.fleet.beginRun("single", "worker", "two", "/work")
	rt.startAsyncRunOn(one, "/work", &AgentConfig{Name: "scout"}, "one", "")
	rt.startAsyncRunOn(two, "/work", &AgentConfig{Name: "worker"}, "two", "")
	<-started
	<-started
	if active, _, _, _ := wake.snapshot(); active != 2 {
		t.Fatalf("active worker holds = %d, want 2", active)
	}
	close(releases["one"])
	waitState(t, one, stateComplete)
	waitWorkerCondition(t, "first worker token release", func() bool {
		active, _, releases, _ := wake.snapshot()
		return active == 1 && releases == 1
	})
	if !wake.isHeld() {
		t.Fatal("one worker completing dropped the other's parent hold")
	}
	close(releases["two"])
	waitState(t, two, stateComplete)
	waitWorkerCondition(t, "two tokens released", func() bool {
		active, _, releases, _ := wake.snapshot()
		return active == 0 && releases == 2
	})
	if !wake.isHeld() {
		t.Fatal("parent hold dropped before grouped notice delivery")
	}
	rt.completions.flush()
	waitWorkerCondition(t, "grouped notice", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(sent) == 1
	})
	mu.Lock()
	content := sent[0]
	mu.Unlock()
	if !strings.Contains(content, "Background tasks completed (2): **scout**, **worker**") {
		t.Fatalf("grouped notice = %q", content)
	}
}

func TestWorkerHoldReleasesOnStopFailureNoNoticeAndSendFailure(t *testing.T) {
	t.Run("stop", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
		notices := make(chan string, 2)
		rt.completions.reset(func(content string, _ bool) error { notices <- content; return nil })
		oldRunChild := runChild
		t.Cleanup(func() { runChild = oldRunChild })
		started := make(chan struct{})
		runChild = func(done <-chan struct{}, _ childRequest) (childResult, error) {
			close(started)
			<-done
			return childResult{}, errCancelled
		}
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		<-started
		run.terminate(stateStopped)
		waitState(t, run, stateStopped)
		waitWorkerCondition(t, "stop release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
		select {
		case <-notices:
		case <-time.After(2 * time.Second):
			t.Fatal("stopped run notice not delivered")
		}
	})

	t.Run("failure", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
		notices := make(chan string, 2)
		rt.completions.reset(func(content string, _ bool) error { notices <- content; return nil })
		oldRunChild := runChild
		t.Cleanup(func() { runChild = oldRunChild })
		runChild = func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Exit: 2, Stderr: "boom"}, nil
		}
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateFailed)
		waitWorkerCondition(t, "failure release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
		select {
		case <-notices:
		case <-time.After(2 * time.Second):
			t.Fatal("failed run notice not delivered")
		}
	})

	t.Run("start error", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
		rt.completions.reset(func(string, bool) error { return nil })
		oldRunChild := runChild
		t.Cleanup(func() { runChild = oldRunChild })
		runChild = func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{}, errors.New("child could not start")
		}
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateFailed)
		waitWorkerCondition(t, "start error release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
	})

	t.Run("send failure", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
		attempts := make(chan struct{}, 2)
		rt.completions.reset(func(string, bool) error {
			attempts <- struct{}{}
			return errors.New("send failed")
		})
		oldRunChild := runChild
		t.Cleanup(func() { runChild = oldRunChild })
		runChild = func(done <-chan struct{}, _ childRequest) (childResult, error) {
			return childResult{Stdout: "ok"}, nil
		}
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		rt.startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
		waitState(t, run, stateComplete)
		waitWorkerCondition(t, "send failure release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
		select {
		case <-attempts:
		case <-time.After(2 * time.Second):
			t.Fatal("send was not attempted")
		}
	})

	t.Run("no notice", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		run.setTurnNotice("")
		rt.acquireWorkerHold(run)
		st := run.addStep("scout", "t", "")
		st.finish(stateComplete, "ok", "", "", 0)
		notifyTurnEnd(run)
		waitWorkerCondition(t, "no-notice release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
	})

	t.Run("stale generation", func(t *testing.T) {
		wake := newFakeWorkerWake()
		rt := newWorkerTestRuntime(t, wake)
		run := rt.fleet.beginRun("single", "scout", "t", "/work")
		run.setTurnNotice("Background task")
		rt.acquireWorkerHold(run)
		st := run.addStep("scout", "t", "")
		st.finish(stateComplete, "ok", "", "", 0)
		rt.mu.Lock()
		rt.generation++
		rt.mu.Unlock()
		notifyTurnEnd(run)
		waitWorkerCondition(t, "stale release", func() bool {
			active, _, releases, _ := wake.snapshot()
			return active == 0 && releases == 1
		})
	})
}

func TestWorkerHoldOnResumeAcquiresBeforeLaunch(t *testing.T) {
	wake := newFakeWorkerWake()
	rt := newWorkerTestRuntime(t, wake)
	setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
	rt.completions.reset(func(string, bool) error { return nil })
	rt.setChildSessionDir(tmp(t))
	oldRunChild := runChild
	t.Cleanup(func() { runChild = oldRunChild })
	started := make(chan string, 2)
	releaseFirst := make(chan struct{})
	calls := 0
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
		calls++
		if calls == 1 {
			wake.logEvent("first-start")
			started <- "first"
			select {
			case <-releaseFirst:
			case <-done:
				return childResult{}, errCancelled
			}
			return childResult{Stdout: "first"}, nil
		}
		wake.logEvent("resume-start")
		if !wake.isHeld() {
			t.Errorf("resumed child started without the parent worker hold")
		}
		started <- "resume"
		return childResult{Stdout: "resumed"}, nil
	}
	run := rt.fleet.beginRun("single", "scout", "first", tmp(t))
	rt.startAsyncRunOn(run, run.cwd, &AgentConfig{Name: "scout"}, "first", "")
	if key := <-started; key != "first" {
		t.Fatalf("started %q, want first", key)
	}
	run.terminate(statePaused)
	waitState(t, run, statePaused)
	waitWorkerCondition(t, "first run release", func() bool {
		_, _, releases, _ := wake.snapshot()
		return releases == 1
	})
	if !wake.isHeld() {
		t.Fatal("first run's release dropped the grace hold")
	}
	wake.handoff()
	resumed := rt.resumeRun(run, "again", 0, 0, run.cwd)
	if key := <-started; key != "resume" {
		t.Fatalf("started %q, want resume", key)
	}
	waitState(t, resumed, stateComplete)
	waitWorkerCondition(t, "resume release", func() bool {
		active, acquires, releases, _ := wake.snapshot()
		return active == 0 && acquires == 2 && releases == 2
	})
	events := wake.events()
	acquireSecond := -1
	for i, event := range events {
		if event == "acquire" && i > 0 {
			acquireSecond = i
			break
		}
	}
	resumeStart := -1
	for i, event := range events {
		if event == "resume-start" {
			resumeStart = i
			break
		}
	}
	if acquireSecond < 0 || resumeStart < 0 || acquireSecond > resumeStart {
		t.Fatalf("resume hold order = %v, want acquire before resume-start", events)
	}
}

func TestWorkerHoldShutdownAndReplacementDoNotDropNewSession(t *testing.T) {
	wake := newFakeWorkerWake()
	rt := newWorkerTestRuntime(t, wake)
	setTestCompletionBatch(t, time.Millisecond, 10*time.Millisecond)
	rt.completions.reset(func(string, bool) error { return nil })
	oldRunChild := runChild
	t.Cleanup(func() { runChild = oldRunChild })
	started := make(chan string, 4)
	releases := map[string]chan struct{}{
		"old": make(chan struct{}),
		"new": make(chan struct{}),
	}
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
		key := "old"
		if strings.Contains(req.Stdin, "new") {
			key = "new"
		}
		started <- key
		select {
		case <-releases[key]:
			return childResult{Stdout: key}, nil
		case <-done:
			return childResult{}, errCancelled
		}
	}
	oldRun := rt.fleet.beginRun("single", "scout", "old", "/work")
	rt.startAsyncRunOn(oldRun, "/work", &AgentConfig{Name: "scout"}, "old", "")
	if key := <-started; key != "old" {
		t.Fatalf("started %q, want old", key)
	}
	// Replacement detaches the old generation's hold without touching a newer one.
	rt.beginSession(sdkContext(), "", "", provenance.Provenance{})
	waitWorkerCondition(t, "replacement old release", func() bool {
		active, _, releases, _ := wake.snapshot()
		return active == 0 && releases == 1
	})
	rt.completions.reset(func(string, bool) error { return nil })
	newRun := rt.fleet.beginRun("single", "scout", "new", "/work")
	rt.startAsyncRunOn(newRun, "/work", &AgentConfig{Name: "scout"}, "new", "")
	if key := <-started; key != "new" {
		t.Fatalf("started %q, want new", key)
	}
	if active, _, _, _ := wake.snapshot(); active != 1 {
		t.Fatalf("new session active holds = %d, want 1", active)
	}
	// The old child settling must not release the new generation's hold.
	close(releases["old"])
	waitState(t, oldRun, stateComplete)
	if active, acquires, releases, _ := wake.snapshot(); active != 1 || acquires != 2 || releases != 1 {
		t.Fatalf("after old settle: active=%d acquires=%d releases=%d, want 1, 2, 1", active, acquires, releases)
	}
	close(releases["new"])
	waitState(t, newRun, stateComplete)
	waitWorkerCondition(t, "new release", func() bool {
		active, _, releases, _ := wake.snapshot()
		return active == 0 && releases == 2
	})
	// Shutdown clears a live hold immediately and later stale notifications cannot double-release it.
	third := rt.fleet.beginRun("single", "scout", "old", "/work")
	releases["third"] = make(chan struct{})
	rt.startAsyncRunOn(third, "/work", &AgentConfig{Name: "scout"}, "old", "")
	if key := <-started; key != "old" {
		t.Fatalf("started %q, want old", key)
	}
	rt.shutdown()
	waitWorkerCondition(t, "shutdown release", func() bool {
		active, _, releases, _ := wake.snapshot()
		return active == 0 && releases == 3
	})
	close(releases["third"])
	waitState(t, third, stateComplete)
	if active, _, releases, _ := wake.snapshot(); active != 0 || releases != 3 {
		t.Fatalf("after stale settle: active=%d releases=%d, want 0, 3", active, releases)
	}
}
