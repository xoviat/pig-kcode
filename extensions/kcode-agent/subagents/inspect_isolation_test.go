package pi_subagents

import (
	"os"
	"strings"
	"testing"
)

func cancelRuntimeForTest(rt *subagentRuntime) {
	rt.mu.Lock()
	cancel := rt.sessionCancel
	rt.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func TestTwoRuntimesHaveIndependentFleetInspectorOpenState(t *testing.T) {
	a := newSubagentRuntime()
	b := newSubagentRuntime()
	t.Cleanup(func() {
		cancelRuntimeForTest(a)
		cancelRuntimeForTest(b)
	})
	if !a.beginFleetInspectorOpen() {
		t.Fatal("runtime A could not open its first inspector")
	}
	if a.beginFleetInspectorOpen() {
		t.Fatal("runtime A allowed a second concurrent inspector")
	}
	if !b.beginFleetInspectorOpen() {
		t.Fatal("runtime A's open inspector blocked runtime B's inspector")
	}
	if b.beginFleetInspectorOpen() {
		t.Fatal("runtime B allowed a second concurrent inspector")
	}
	a.endFleetInspector()
	b.endFleetInspector()
	if !a.beginFleetInspectorOpen() {
		t.Fatal("A could not reopen its inspector after closing")
	}
	if !b.beginFleetInspectorOpen() {
		t.Fatal("A's inspector state leaked into B")
	}
	a.endFleetInspector()
	b.endFleetInspector()
}

func TestTwoRuntimesResolveInspectorTargetsFromTheirOwnFleets(t *testing.T) {
	a := newSubagentRuntime()
	b := newSubagentRuntime()
	t.Cleanup(func() {
		cancelRuntimeForTest(a)
		cancelRuntimeForTest(b)
	})
	sessionA := writeSessionFile(t, "{\"type\":\"session\",\"id\":\"a\"}\n")
	sessionB := writeSessionFile(t, "{\"type\":\"session\",\"id\":\"b\"}\n")
	runA := a.fleet.beginRun("single", "alpha", "t", "/a")
	stepA := runA.addStep("alpha", "t", "")
	stepA.state = stateComplete
	stepA.session = sessionA
	runB := b.fleet.beginRun("single", "beta", "t", "/b")
	stepB := runB.addStep("beta", "t", "")
	stepB.state = stateComplete
	stepB.session = sessionB
	eq(t, runA.id, runB.id, "the same run id exists in both sessions")

	targetA, msgA := a.resolveInspectorTarget(map[string]any{"id": runA.id, "index": 0})
	targetB, msgB := b.resolveInspectorTarget(map[string]any{"id": runB.id, "index": 0})
	if msgA != "" || msgB != "" {
		t.Fatalf("resolutions: A=%q B=%q", msgA, msgB)
	}
	if targetA.Agent != "alpha" || targetA.Cwd != "/a" || targetA.Session != sessionA {
		t.Errorf("runtime A target = %+v", targetA)
	}
	if targetB.Agent != "beta" || targetB.Cwd != "/b" || targetB.Session != sessionB {
		t.Errorf("runtime B target = %+v", targetB)
	}
	outA, err := a.handleInspectorAction("inspector.command", map[string]any{"id": runA.id, "index": 0})
	if err != nil {
		t.Fatal(err)
	}
	outB, err := b.handleInspectorAction("inspector.command", map[string]any{"id": runB.id, "index": 0})
	if err != nil {
		t.Fatal(err)
	}
	cmdA, cmdB := outA.(explicitOK).Content, outB.(explicitOK).Content
	if !strings.Contains(cmdA, sessionA) || strings.Contains(cmdA, sessionB) {
		t.Errorf("runtime A command = %q", cmdA)
	}
	if !strings.Contains(cmdB, sessionB) || strings.Contains(cmdB, sessionA) {
		t.Errorf("runtime B command = %q", cmdB)
	}
}

func TestTwoRuntimesOwnInspectTempSnapshotCleanup(t *testing.T) {
	a := newSubagentRuntime()
	b := newSubagentRuntime()
	t.Cleanup(func() {
		a.closeInspectTempFiles()
		b.closeInspectTempFiles()
		cancelRuntimeForTest(a)
		cancelRuntimeForTest(b)
	})
	src := writeSessionFile(t, "{\"type\":\"session\"}\n")
	pathA, err := a.snapshotSessionForInspect(src)
	if err != nil {
		t.Fatal(err)
	}
	pathB, err := b.snapshotSessionForInspect(src)
	if err != nil {
		t.Fatal(err)
	}
	a.inspectMu.Lock()
	_, heldA := a.inspectHeld[pathA]
	_, aHasB := a.inspectHeld[pathB]
	a.inspectMu.Unlock()
	b.inspectMu.Lock()
	_, heldB := b.inspectHeld[pathB]
	_, bHasA := b.inspectHeld[pathA]
	b.inspectMu.Unlock()
	if !heldA || !heldB || aHasB || bHasA {
		t.Fatalf("snapshot ownership crossed runtimes: a=%v b=%v aHasB=%v bHasA=%v", heldA, heldB, aHasB, bHasA)
	}

	a.shutdown() // session shutdown of A only cleans A's snapshots
	if _, err := os.Stat(pathA); !os.IsNotExist(err) {
		t.Errorf("A's snapshot survived A's shutdown: %v", err)
	}
	if _, err := os.Stat(pathB); err != nil {
		t.Errorf("A's shutdown removed B's snapshot: %v", err)
	}
	b.shutdown()
	if _, err := os.Stat(pathB); !os.IsNotExist(err) {
		t.Errorf("B's snapshot survived B's shutdown: %v", err)
	}
}

func TestInspectorPluginSnapshotUsesDispatchingRuntime(t *testing.T) {
	spawned := stubInspect(t, "wt-session")
	a := newSubagentRuntime()
	b := newSubagentRuntime()
	t.Cleanup(func() {
		a.closeInspectTempFiles()
		b.closeInspectTempFiles()
		cancelRuntimeForTest(a)
		cancelRuntimeForTest(b)
	})
	src := writeSessionFile(t, "{\"type\":\"session\"}\n")
	run := a.fleet.beginRun("single", "scout", "t", "/a")
	step := run.addStep("scout", "t", "")
	step.state = stateComplete
	step.session = src

	if _, err := a.handleInspectorAction("inspector.open", map[string]any{"id": run.id, "index": 0}); err != nil {
		t.Fatalf("open: %v", err)
	}
	if len(*spawned) != 1 {
		t.Fatalf("spawned %d tabs, want 1", len(*spawned))
	}
	argv := (*spawned)[0]
	copyPath := ""
	for i, arg := range argv {
		if arg == "--session" && i+1 < len(argv) {
			copyPath = argv[i+1]
		}
	}
	if copyPath == "" || copyPath == src {
		t.Fatalf("tab did not open a snapshot copy: %v", argv)
	}
	a.inspectMu.Lock()
	_, ownedByA := a.inspectHeld[copyPath]
	a.inspectMu.Unlock()
	b.inspectMu.Lock()
	_, ownedByB := b.inspectHeld[copyPath]
	b.inspectMu.Unlock()
	defaultRuntime.inspectMu.Lock()
	_, ownedByDefault := defaultRuntime.inspectHeld[copyPath]
	defaultRuntime.inspectMu.Unlock()
	if !ownedByA || ownedByB || ownedByDefault {
		t.Fatalf("snapshot owner mismatch: a=%v b=%v default=%v", ownedByA, ownedByB, ownedByDefault)
	}
	a.shutdown()
	if _, err := os.Stat(copyPath); !os.IsNotExist(err) {
		t.Errorf("A's inspector snapshot survived A's shutdown: %v", err)
	}
}
