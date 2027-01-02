package pi_subagents

import (
	"testing"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// Internals for the external tests (run_host_test.go, which uses the fake host of package pi_subagents_test).

type ChildRequest = childRequest
type ChildResult = childResult

var (
	Eq           = eq
	WriteFile    = writeFile
	Tmp          = tmp
	AgentMD      = agentMD
	WithTempHome = withTempHome
	// SingleOutputPath is the output file a run with `output` binds (runopts.go): an external test derives the
	// path from the async receipt's run id the way the run itself does.
	SingleOutputPath    = singleOutputPath
	SingleOutputPathFor = singleOutputPathFor
	// SetChildSessionDir pins the directory a launch gives its child's session (the start hook derives it from the
	// host's session, which the fake reports without one); fork_host_test.go needs it set before a forked launch.
	// ChildSessionDirFor reads it back so a test can restore what it replaced.
	SetChildSessionDir = setChildSessionDir
	ChildSessionDirFor = childSessionDirFor
)

// ErrCancelled is the child runner's cancellation error: the run's control channel closed (a stop, an interrupt, or
// the deadline) and the child ended with it.
var ErrCancelled = errCancelled

// SetRunChild replaces the child runner for one test.
func SetRunChild(t *testing.T, f func(done <-chan struct{}, req ChildRequest) (ChildResult, error)) {
	old := runChild
	t.Cleanup(func() {
		// A detached child may still be starting when its test ends, and it reads the runner when it starts:
		// wait for the registry to settle first, so the swap is ordered after that read (the race detector sees
		// the otherwise unsynchronized pair, and a run that never settles must not hold the cleanup forever).
		waitForRunsToSettle()
		runChild = old
	})
	runChild = f
}

// waitForRunsToSettle waits for the runs still in the registry to end, or for a second.
func waitForRunsToSettle() {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(fleet.active()) > 0 || anyRuntimeActive() || anyRuntimeHasChildren() || defaultRuntime.hasChildren() {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		// A settle persists its sidecar after publishing the completed state; wait
		// for in-flight writers so a test's TempDir cleanup cannot race a write.
		fleet.persistMu.Lock()
		fleet.persistMu.Unlock()
		runtimeRegistry.Range(func(key, _ any) bool {
			if rt, ok := key.(*subagentRuntime); ok && rt.fleet != nil {
				rt.fleet.persistMu.Lock()
				rt.fleet.persistMu.Unlock()
			}
			return true
		})
		return
	}
}

// WaitForRunsToSettle is waitForRunsToSettle for the external tests: every run is
// a background run now, so a test that asserts what the child got waits for the
// detached run to finish before reading the requests it recorded.
var WaitForRunsToSettle = waitForRunsToSettle

// ToolParamNames are the implemented parameters of the subagent tool's schema.
func ToolParamNames() []string {
	props, _ := toolDefs()[subagentName].Parameters["properties"].(map[string]any)
	var names []string
	for k := range props {
		names = append(names, k)
	}
	return names
}

var Refusal = refusal

// NewTestExtension is the extension the fake-host tests drive. The package
// root's Extension() is the only factory a build ever loads — one program,
// one extension (kcode-agent) — so the standalone constructors are gone and
// the host tests build their extension here instead.
func NewTestExtension() *sdk.Extension {
	e := sdk.New(extensionID)
	Register(e)
	return e
}

// NewTestExtensionWithController is NewTestExtension with a fake parent
// activity-lease controller, so host tests can observe the production parent
// wiring.
func NewTestExtensionWithController(activities ActivityController) *sdk.Extension {
	e := sdk.New(extensionID)
	RegisterWithActivityController(e, activities)
	return e
}

// The session id a start hook binds (parent.go) — a host test that fires session_start leaves one behind for every
// test after it, the way it leaves the session directory, so a test reads the id back and puts it where it found it.
var (
	ParentSessionIDForTest    = parentSessionIDFor
	SetParentSessionIDForTest = setParentSessionID
)

// RuntimeCountForTest reports how many extension runtimes remain registered;
// shutdown removes its runtime so hosted tests can assert cleanup.
func RuntimeCountForTest() int {
	n := 0
	runtimeRegistry.Range(func(any, any) bool { n++; return true })
	return n
}
