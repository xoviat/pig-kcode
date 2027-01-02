package pi_subagents_test

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	sub "github.com/xoviat/pig-kcode/subagents"
)

// hostActivityLease is one host-level activity lease on the parent session.
type hostActivityLease struct {
	ctrl    *hostActivityController
	kind    string
	owner   string
	display bool
	once    sync.Once
}

func (l *hostActivityLease) Close() {
	if l == nil || l.ctrl == nil {
		return
	}
	l.once.Do(func() { l.ctrl.closeLease(l) })
}

// hostActivityController models pwr's generic activity controller at the
// host boundary: the parent run source and the subagent worker source use the
// same API and independent leases.
type hostActivityController struct {
	mu          sync.Mutex
	active      map[string]int
	closedKinds map[string]int
	acquires    int
	closes      int
	events      []string
}

func newHostActivityController() *hostActivityController {
	return &hostActivityController{
		active:      map[string]int{},
		closedKinds: map[string]int{},
	}
}

func (c *hostActivityController) Acquire(kind string, owner string, display bool) sub.ActivityLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	lease := &hostActivityLease{ctrl: c, kind: kind, owner: owner, display: display}
	c.active[kind]++
	c.acquires++
	c.events = append(c.events, "acquire:"+kind+":"+owner)
	return lease
}

func (c *hostActivityController) closeLease(l *hostActivityLease) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active[l.kind] > 0 {
		c.active[l.kind]--
	}
	c.closedKinds[l.kind]++
	c.closes++
	c.events = append(c.events, "close:"+l.kind+":"+l.owner)
}

func (c *hostActivityController) record(event string) {
	c.mu.Lock()
	c.events = append(c.events, event)
	c.mu.Unlock()
}

func (c *hostActivityController) snapshot() (workerActive, workerCloses, runActive int, events []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active["workers"], c.closedKinds["workers"], c.active["run"], append([]string(nil), c.events...)
}

func (c *hostActivityController) eventIndex(event string) int {
	_, _, _, events := c.snapshot()
	for i, got := range events {
		if got == event {
			return i
		}
	}
	return -1
}

func indexOfHostPrefix(events []string, prefix string) int {
	for i, event := range events {
		if strings.HasPrefix(event, prefix) {
			return i
		}
	}
	return -1
}

func waitHostCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestSDKParentWorkerHoldContinuityThroughParentAgentStart drives the
// production subagents extension wiring through a real SDK child. The parent
// worker lease is acquired before launch, stays held through the child's
// session_shutdown disposal and notice send, and is released only after the
// parent's agent_start handler acquires the run lease (the composed root
// registers pwr's handler before subagents; this extension models that order
// with a preceding run-lease handler).
func TestSDKParentWorkerHoldContinuityThroughParentAgentStart(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	ctrl := newHostActivityController()

	e := sdk.New("worker-hold")
	var runMu sync.Mutex
	var runLease sub.ActivityLease
	e.OnEvent(sdk.EventAgentStart, func(sdk.Context, map[string]any) (any, error) {
		ctrl.record("parent-agent-start")
		lease := ctrl.Acquire("run", "agent", false)
		runMu.Lock()
		runLease = lease
		runMu.Unlock()
		return nil, nil
	})
	e.OnEvent(sdk.EventAgentSettled, func(sdk.Context, map[string]any) (any, error) {
		ctrl.record("parent-agent-settled")
		runMu.Lock()
		lease := runLease
		runLease = nil
		runMu.Unlock()
		if lease != nil {
			lease.Close()
		}
		return nil, nil
	})
	sub.RegisterWithActivityController(e, ctrl)

	var f *fakeChildHost
	h := StartHost(t, e, HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		switch {
		case method == "childSession.create":
			workerActive, workerCloses, _, _ := ctrl.snapshot()
			if workerActive != 1 || workerCloses != 0 {
				t.Errorf("child session create with worker active=%d closes=%d, want parent worker lease first", workerActive, workerCloses)
			}
			ctrl.record("child-create")
		case method == "childSession.emit" && strings.Contains(mustJSON(args), "session_shutdown"):
			workerActive, workerCloses, _, _ := ctrl.snapshot()
			if workerActive != 1 || workerCloses != 0 {
				t.Errorf("child session_shutdown disposed after the parent worker hold dropped: active=%d closes=%d", workerActive, workerCloses)
			}
			ctrl.record("child-dispose")
		case method == "sendMessage":
			workerActive, workerCloses, runActive, _ := ctrl.snapshot()
			if workerActive != 1 || workerCloses != 0 {
				t.Errorf("completion send ran after the parent worker hold dropped: active=%d closes=%d", workerActive, workerCloses)
			}
			if runActive != 0 {
				t.Errorf("parent run lease was active before agent_start: %d", runActive)
			}
			ctrl.record("send")
		}
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "worker-hold"
	f.parentDir = tmp(t)
	f.parentFile = filepath.Join(f.parentDir, "2026_worker-hold.jsonl")
	writeFile(t, f.parentFile, "{\"type\":\"session\",\"id\":\"worker-hold\"}\n")
	h.Fire("session_start", map[string]any{"reason": "startup"})

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "t"})
	eq(t, failure, "", "launch")
	_ = asyncRunID(t, raw)
	waitForHostCall(t, h, "sendMessage", 5*time.Second)
	waitHostCondition(t, "child disposal and notice send", func() bool {
		return ctrl.eventIndex("child-dispose") >= 0 && ctrl.eventIndex("send") >= 0
	})

	workerActive, workerCloses, runActive, events := ctrl.snapshot()
	if workerActive != 1 || workerCloses != 0 || runActive != 0 {
		t.Fatalf("after send before parent start: workerActive=%d workerCloses=%d runActive=%d events=%v", workerActive, workerCloses, runActive, events)
	}
	acquire := indexOfHostPrefix(events, "acquire:workers:")
	create := ctrl.eventIndex("child-create")
	dispose := ctrl.eventIndex("child-dispose")
	send := ctrl.eventIndex("send")
	closeWorker := indexOfHostPrefix(events, "close:workers:")
	if acquire < 0 || create < 0 || dispose < 0 || send < 0 || closeWorker >= 0 {
		t.Fatalf("worker hold events = %v, want acquire, create, dispose, send, and no close before parent start", events)
	}
	if !(acquire < create && create < dispose && dispose < send) {
		t.Fatalf("event order = %v, want acquire < child-create < child-dispose < send", events)
	}

	// Parent agent_start: the preceding pwr-like handler acquires the run
	// lease before subagents closes the pending worker handoff.
	h.FireAll("agent_start", map[string]any{})
	workerActive, workerCloses, runActive, events = ctrl.snapshot()
	if workerActive != 0 || workerCloses != 1 || runActive != 1 {
		t.Fatalf("after parent agent_start: workerActive=%d workerCloses=%d runActive=%d events=%v", workerActive, workerCloses, runActive, events)
	}
	runAcquire := indexOfHostPrefix(events, "acquire:run:")
	closeWorker = indexOfHostPrefix(events, "close:workers:")
	parentStart := ctrl.eventIndex("parent-agent-start")
	if runAcquire < 0 || closeWorker < 0 || parentStart < 0 || !(parentStart < runAcquire && runAcquire < closeWorker) {
		t.Fatalf("parent start order = %v, want parent-agent-start < acquire:run < close:workers", events)
	}

	h.FireAll("agent_settled", map[string]any{})
	workerActive, workerCloses, runActive, events = ctrl.snapshot()
	if workerActive != 0 || workerCloses != 1 || runActive != 0 {
		t.Fatalf("after agent_settled: workerActive=%d workerCloses=%d runActive=%d events=%v", workerActive, workerCloses, runActive, events)
	}
	if closeRun := indexOfHostPrefix(events, "close:run:"); closeRun < 0 || closeRun < closeWorker {
		t.Fatalf("run lease close not after worker handoff: %v", events)
	}

	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
}
