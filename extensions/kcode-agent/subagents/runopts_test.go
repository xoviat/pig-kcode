package pi_subagents

// The three run options the port honors — `timeoutMs` / `maxRuntimeMs`, `checkpointBeforeDeadlineMs` and `output` —
// against the original's rules and texts (its subagent-executor.ts, subagent-runner.ts and single-output.ts). Written
// before the code in runopts.go, like the rest of the running addition.

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/link"
)

func TestRunTimeoutParamIsTheOriginals(t *testing.T) {
	for _, c := range []struct {
		what   string
		params map[string]any
		want   int
		err    string
	}{
		// the single-agent default: 30 minutes, the original's DEFAULT_FOREGROUND_TIMEOUT_MS
		{"no timeout set", map[string]any{}, defaultRunTimeoutMs, ""},
		{"a JSON null is unset", map[string]any{"timeoutMs": nil, "maxRuntimeMs": nil}, defaultRunTimeoutMs, ""},
		{"the call's timeoutMs", map[string]any{"timeoutMs": 5_000}, 5_000, ""},
		{"a JSON number", map[string]any{"timeoutMs": float64(5_000)}, 5_000, ""},
		{"the alias maxRuntimeMs", map[string]any{"maxRuntimeMs": 7_000}, 7_000, ""},
		{"the aliases agree", map[string]any{"timeoutMs": 5_000, "maxRuntimeMs": 5_000}, 5_000, ""},
		{"zero", map[string]any{"timeoutMs": 0}, 0, "timeoutMs must be a positive integer."},
		{"negative", map[string]any{"timeoutMs": -1}, 0, "timeoutMs must be a positive integer."},
		{"fractional", map[string]any{"timeoutMs": 1.5}, 0, "timeoutMs must be a positive integer."},
		{"a string", map[string]any{"timeoutMs": "5000"}, 0, "timeoutMs must be a positive integer."},
		{"the alias zero", map[string]any{"maxRuntimeMs": 0}, 0, "maxRuntimeMs must be a positive integer."},
		{"the alias too large", map[string]any{"maxRuntimeMs": 2_147_483_648}, 0, "maxRuntimeMs must be a positive integer no larger than 2147483647."},
		{"too large", map[string]any{"timeoutMs": 2_147_483_648}, 0, "timeoutMs must be a positive integer no larger than 2147483647."},
		{"the aliases disagree", map[string]any{"timeoutMs": 5_000, "maxRuntimeMs": 6_000}, 0, "timeoutMs and maxRuntimeMs are aliases; provide only one value or use the same value for both."},
		// each value is validated before the aliases are compared
		{"an invalid value with an alias", map[string]any{"timeoutMs": "x", "maxRuntimeMs": 6_000}, 0, "timeoutMs must be a positive integer."},
	} {
		got, msg := runTimeoutParam(c.params)
		eq(t, []any{got, msg}, []any{c.want, c.err}, c.what)
	}
}

func TestCheckpointDefaultLeadIsThreeMinutesAndExplicitValueWins(t *testing.T) {
	if defaultCheckpointBeforeDeadlineMs != 180_000 {
		t.Fatalf("default checkpoint lead = %d, want 180000", defaultCheckpointBeforeDeadlineMs)
	}
	got, msg := checkpointParam(map[string]any{})
	eq(t, []any{got, msg}, []any{180_000, ""}, "default lead")
	got, msg = checkpointParam(map[string]any{"checkpointBeforeDeadlineMs": 12_345})
	eq(t, []any{got, msg}, []any{12_345, ""}, "explicit override")
}

func TestCheckpointParamIsBoundedLikeTheOriginal(t *testing.T) {
	for _, c := range []struct {
		params map[string]any
		want   int
		err    string
	}{
		{map[string]any{}, defaultCheckpointBeforeDeadlineMs, ""},
		{map[string]any{"checkpointBeforeDeadlineMs": nil}, defaultCheckpointBeforeDeadlineMs, ""},
		{map[string]any{"checkpointBeforeDeadlineMs": 5_000}, 5_000, ""},
		{map[string]any{"checkpointBeforeDeadlineMs": 2_147_483_647}, 2_147_483_647, ""},
		{map[string]any{"checkpointBeforeDeadlineMs": 0}, 0, "checkpointBeforeDeadlineMs must be a positive integer no larger than 2147483647."},
		{map[string]any{"checkpointBeforeDeadlineMs": -1}, 0, "checkpointBeforeDeadlineMs must be a positive integer no larger than 2147483647."},
		{map[string]any{"checkpointBeforeDeadlineMs": 1.5}, 0, "checkpointBeforeDeadlineMs must be a positive integer no larger than 2147483647."},
		{map[string]any{"checkpointBeforeDeadlineMs": "5000"}, 0, "checkpointBeforeDeadlineMs must be a positive integer no larger than 2147483647."},
		{map[string]any{"checkpointBeforeDeadlineMs": 2_147_483_648}, 0, "checkpointBeforeDeadlineMs must be a positive integer no larger than 2147483647."},
	} {
		got, msg := checkpointParam(c.params)
		eq(t, []any{got, msg}, []any{c.want, c.err}, "checkpoint of the call")
	}
}

func TestSingleOutputPathLandsUnderTheRunsArtifacts(t *testing.T) {
	setParentSessionID("") // exact paths: a host test's session id must not leak into this one
	t.Cleanup(func() { setParentSessionID("") })
	session := filepath.Join("home", "sessions", "s1")
	// the original's resolveSingleRunOutputBaseDir: <artifacts>/outputs/<run id>, session-scoped when the session has
	// a directory, the temp artifacts root otherwise
	relative := singleOutputPath("notes/report.md", "run-7", session)
	eq(t, relative, filepath.Join(session, "subagent-artifacts", "outputs", "run-7", "notes", "report.md"), "relative, session-scoped")
	headless := singleOutputPath("report.md", "run-7", "")
	eq(t, headless, filepath.Join(os.TempDir(), "pi-subagents", "artifacts", "outputs", "run-7", "report.md"), "relative, no session directory")
	abs := filepath.Join(t.TempDir(), "where.md")
	eq(t, singleOutputPath(abs, "run-7", session), filepath.Clean(abs), "absolute as written")
	eq(t, singleOutputPath("", "run-7", session), "", "no output")
	eq(t, singleOutputPath("false", "run-7", session), "", "output: false")
	eq(t, singleOutputPath("true", "run-7", session), "", "output: true without an agent default")
	// one path segment, whatever the id looks like
	eq(t, singleOutputPath("r.md", "odd id", session),
		filepath.Join(session, "subagent-artifacts", "outputs", "odd_id", "r.md"), "the run id is sanitized")

	// with a session id (a session always has one): run-1 repeats across sessions that share a session directory, so
	// the id is a segment of its own (PR #79 item 7)
	setParentSessionID("sess 1")
	eq(t, singleOutputPath("notes/report.md", "run-7", session),
		filepath.Join(session, "subagent-artifacts", "outputs", "sess_1", "run-7", "notes", "report.md"),
		"the session id keeps run ids apart")
	eq(t, singleOutputPath("report.md", "run-7", ""),
		filepath.Join(os.TempDir(), "pi-subagents", "artifacts", "outputs", "sess_1", "run-7", "report.md"),
		"the temp root is session-scoped too")
}

func TestPathWithinDir(t *testing.T) {
	cwd := filepath.Join("home", "work", "repo")
	eq(t, pathWithinDir(filepath.Join(cwd, "notes", "report.md"), cwd), true, "inside")
	eq(t, pathWithinDir(cwd, cwd), true, "the dir itself")
	eq(t, pathWithinDir(filepath.Join(cwd, "..", "elsewhere.md"), cwd), false, "a .. escape")
	eq(t, pathWithinDir(filepath.Join("home", "work", "elsewhere.md"), cwd), false, "a sibling")
	eq(t, pathWithinDir("", cwd), false, "no path")
	eq(t, pathWithinDir(filepath.Join(cwd, "out.md"), ""), false, "no dir")
}

func TestOutputInstructionIsTheOriginals(t *testing.T) {
	cwd := filepath.Join(string(filepath.Separator), "w")
	inside := filepath.Join(cwd, "out.md")
	writeCapable := &AgentConfig{Name: "a", Tools: []string{"read", "bash"}}
	eq(t, injectSingleOutputInstruction("do it", inside, cwd, writeCapable, nil),
		"do it\n\n---\n**Output:**\n"+
			"Write your findings to exactly this path: "+inside+"\n"+
			"This path is authoritative for this run.\n"+
			"Ignore any other output filename or output path mentioned elsewhere, including output destinations in the base agent prompt, system prompt, or task instructions.",
		"a child that can write is told the path")
	// a path outside the run's cwd: the child's write tools cannot reach it, so the original's read-only wording
	// sends the artifact back for the runtime to persist (which no tool permission gates)
	outside := filepath.Join(string(filepath.Separator), "elsewhere", "out.md")
	if !strings.Contains(injectSingleOutputInstruction("do it", outside, cwd, writeCapable, nil),
		"Return the complete artifact in your final response.\nThe runtime will persist it to exactly this path: "+outside+"\n") {
		t.Errorf("the outside-cwd wording: %q", injectSingleOutputInstruction("do it", outside, cwd, writeCapable, nil))
	}
	readOnly := &AgentConfig{Name: "a", Tools: []string{"read", "grep", "find", "ls"}}
	eq(t, hasOutputWriteCapability(readOnly, nil), false, "read-only tools")
	if !strings.Contains(injectSingleOutputInstruction("do it", inside, cwd, readOnly, nil),
		"Return the complete artifact in your final response.\nThe runtime will persist it to exactly this path: "+inside+"\n") {
		t.Errorf("the read-only wording: %q", injectSingleOutputInstruction("do it", inside, cwd, readOnly, nil))
	}
	eq(t, hasOutputWriteCapability(&AgentConfig{Name: "a"}, nil), true, "no tools declared")
	eq(t, hasOutputWriteCapability(&AgentConfig{Name: "a", Tools: []string{}}, nil), false, "an empty list is read-only")
	eq(t, hasOutputWriteCapability(&AgentConfig{Name: "a", Tools: []string{"read"}, McpDirectTools: []string{"x"}}, nil), true, "one MCP tool")
	eq(t, injectSingleOutputInstruction("do it", "", cwd, readOnly, nil), "do it", "no path, no instruction")
}

// The write capability follows the same effective tool set as the spawn: a
// child that mirrors a writable parent writes its answer itself even when
// the agent definition only names read-only tools, and a child of a
// read-only parent gets the read-only wording.
func TestCapabilityFollowsTheParentTools(t *testing.T) {
	readOnly := &AgentConfig{Name: "a", Tools: []string{"read", "grep"}}
	eq(t, hasOutputWriteCapability(readOnly, []string{"bash"}), true, "the parent's tools can write")
	eq(t, hasOutputWriteCapability(&AgentConfig{Name: "a"}, []string{"read", "grep"}), false, "a read-only parent")
	cwd := filepath.Join(string(filepath.Separator), "w")
	inside := filepath.Join(cwd, "out.md")
	if !strings.Contains(injectSingleOutputInstruction("do it", inside, cwd, readOnly, []string{"bash"}),
		"Write your findings to exactly this path:") {
		t.Errorf("a writable parent must get the write wording")
	}
}

func TestContextParamIsTheOriginals(t *testing.T) {
	mode, msg := contextParam(map[string]any{})
	eq(t, []string{mode, msg}, []string{"fresh", ""}, "unset is fresh")
	mode, msg = contextParam(map[string]any{"context": nil})
	eq(t, []string{mode, msg}, []string{"fresh", ""}, "a JSON null is unset")
	mode, msg = contextParam(map[string]any{"context": "fork"})
	eq(t, []string{mode, msg}, []string{"fork", ""}, "fork")
	_, msg = contextParam(map[string]any{"context": "x"})
	eq(t, msg, "Unsupported context 'x'; expected 'fresh' or 'fork'.", "the original's refusal")
	_, msg = contextParam(map[string]any{"context": 5})
	eq(t, msg, "Unsupported context '5'; expected 'fresh' or 'fork'.", "a non-string, String()ed as the original does")
}

func TestPersistOutputFileOnlyReturnsTheReferenceOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.md")
	answer := "the findings"
	display := persistOutput(path, answer, captureOutputSnapshot(path), 0, "file-only")
	absolute, _ := filepath.Abs(path)
	eq(t, display, "Output saved to: "+absolute+" (12 B, 1 line). Read this file if needed.", "file-only is the compact reference")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	eq(t, string(body), answer, "the file still holds the answer")
	// a failed child stays inline even when the mode is file-only (the original keeps failures for debugging)
	eq(t, persistOutput(path, "half", captureOutputSnapshot(path), 1, "file-only"), "half", "a failed child is inline")
}

func TestOutputReferenceText(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.md")
	answer := "the findings"
	display := persistOutput(path, answer, captureOutputSnapshot(path), 0, "inline")
	absolute, _ := filepath.Abs(path)
	eq(t, display, "the findings\n\nOutput saved to: "+absolute+" (12 B, 1 line). Read this file if needed.", "the reference line")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	eq(t, string(body), answer, "the file holds the answer, not the reference")

	// bytes and lines, as single-output.ts formats them
	eq(t, formatOutputBytes(1023), "1023 B", "bytes")
	eq(t, formatOutputBytes(2048), "2.0 KB", "kilobytes")
	eq(t, formatOutputBytes(1024*1024), "1.0 MB", "megabytes")
	eq(t, countOutputLines(""), 0, "empty")
	eq(t, countOutputLines("one"), 1, "no trailing break")
	eq(t, countOutputLines("one\n"), 1, "a trailing break")
	eq(t, countOutputLines("one\ntwo\r\nthree\r"), 3, "every break style")
	eq(t, lineWord(1), "line", "singular")
	eq(t, lineWord(2), "lines", "plural")
}

func TestPersistOutputKeepsWhatTheChildWrote(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.md")
	before := captureOutputSnapshot(path) // nothing there yet
	if err := os.WriteFile(path, []byte("written by the child"), 0o644); err != nil {
		t.Fatal(err)
	}
	display := persistOutput(path, "the stdout answer", before, 0, "inline")
	if !strings.HasPrefix(display, "written by the child\n\nOutput saved to: ") {
		t.Errorf("the child's file is the answer: %q", display)
	}
	body, _ := os.ReadFile(path)
	eq(t, string(body), "written by the child", "the child's file is not overwritten")
}

func TestPersistOutputOnlyRunsForASuccessfulChild(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.md")
	before := captureOutputSnapshot(path)
	eq(t, persistOutput(path, "half an answer", before, 1, "inline"), "half an answer", "a failed child gets no output file")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the file exists after a failure: %v", err)
	}
	eq(t, persistOutput("", "answer", before, 0, "inline"), "answer", "no output path")
	// a save failure is reported in the answer, as the original's Output file error line
	blocking := filepath.Join(dir, "blocking")
	if err := os.MkdirAll(blocking, 0o755); err != nil {
		t.Fatal(err)
	}
	display := persistOutput(blocking, "answer", captureOutputSnapshot(blocking), 0, "inline")
	if !strings.Contains(display, "\n\nOutput file error: "+blocking+"\n") {
		t.Errorf("the save error: %q", display)
	}
}

// The checkpoint is scheduled `lead` before the deadline, and never less than a second after launch: the original's
// "does not schedule a checkpoint less than one second after launch".
func TestCheckpointDelayIsTheOriginalsGuard(t *testing.T) {
	eq(t, checkpointDelay(2*time.Second, 500*time.Millisecond), 1_500*time.Millisecond, "scheduled")
	eq(t, checkpointDelay(2*time.Second, time.Second), time.Second, "exactly a second after launch is scheduled")
	eq(t, checkpointDelay(2*time.Second, 1_500*time.Millisecond), time.Duration(0), "under a second after launch is not")
	eq(t, checkpointDelay(3*time.Second, 1_500*time.Millisecond), 1_500*time.Millisecond, "scheduled with a longer deadline")
	eq(t, checkpointDelay(800*time.Millisecond, 100*time.Millisecond), time.Duration(0), "a short lead is not")
	eq(t, checkpointDelay(time.Second, time.Millisecond), time.Duration(0), "the guard is on the launch, not the lead")
	eq(t, checkpointMessage(30),
		"Deadline checkpoint from the runner: this run is killed in about 30 seconds. "+
			"The runtime has stopped your background tasks. Stop work now and make NO further tool calls. "+
			"Reply with a concise handoff containing: changed files, build/test state, remaining work, and commit/PR state.",
		"the handoff steer text")
}

// A run with a deadline ends at it, with the original's terminal timeout text — not as a cancellation.
func TestDeadlineEndsTheRunWithTheTimeoutText(t *testing.T) {
	fleet.reset()
	t.Cleanup(fleet.reset)
	blockingRunner(t)
	run := fleet.beginRun("single", "scout", "t", "/work")
	run.setLaunchOptions(150, 0, "")
	_, st, err := runAgent(nil, "/work", &AgentConfig{Name: "scout"}, "t", "", run)
	if err == nil || err.Error() != "Subagent timed out after 150ms." {
		t.Errorf("error: %v", err)
	}
	eq(t, st.state, stateFailed, "the step failed")
	eq(t, run.state(), stateFailed, "the run failed")
	eq(t, run.didTimeout(), true, "the deadline fired")
	// a run explicitly created without a deadline arms nothing
	plain := fleet.beginRun("single", "scout", "t", "/work")
	plain.setLaunchOptions(0, 0, "")
	plain.armDeadline()
	eq(t, []any{plain.deadlineArmed, plain.deadlineTimer != nil}, []any{false, false}, "no deadline, no timer")
}

// The async single run's pre-deadline checkpoint steer: the original's text, into the running child's turn at the
// host's next safe point, with the run's deadline still killing it (its deadline-checkpoint.test.ts).
func TestAsyncDeadlineCheckpointSteersTheRunningChild(t *testing.T) {
	fleet.reset()
	t.Cleanup(fleet.reset)
	blockingRunner(t)
	run := fleet.beginRun("single", "scout", "t", "/work")
	run.setLaunchOptions(2_000, 1_000, "") // the steer is due 1s after launch, the deadline 2s after
	result := make(chan error, 1)
	go func() {
		_, _, err := runAgent(nil, "/work", &AgentConfig{Name: "scout"}, "t", "", run)
		result <- err
	}()
	waitState(t, run, stateRunning)
	select {
	case message := <-steeredMessages:
		for _, want := range []string{
			"Deadline checkpoint from the runner",
			"this run is killed in about 1 seconds",
			"The runtime has stopped your background tasks",
			"NO further tool calls",
			"changed files, build/test state, remaining work, and commit/PR state",
		} {
			if !strings.Contains(message, want) {
				t.Errorf("checkpoint %q is missing %q", message, want)
			}
		}
	case <-time.After(4 * time.Second):
		t.Fatal("the checkpoint steer never arrived")
	}
	eq(t, len(run.steps), 1, "the steer joined the running turn, it did not queue another")
	select {
	case err := <-result:
		if err == nil || err.Error() != "Subagent timed out after 2000ms." {
			t.Errorf("the deadline still kills the run: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("the deadline never fired")
	}
}

// A run that settles keeps no timer, and the notification of a run killed by its deadline is the original's failure.
func TestDeadlineTimersStopWhenTheRunSettles(t *testing.T) {
	fleet.reset()
	t.Cleanup(fleet.reset)
	notices := captureCompletions(t)
	answerRunner(t, "all good")
	run := fleet.beginRun("single", "scout", "t", "/work")
	run.setLaunchOptions(60_000, 30_000, "")
	startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	waitState(t, run, stateComplete)
	// the step settles before runAgent returns, and its defer stops the timers a moment later
	deadline := time.Now().Add(2 * time.Second)
	for !runTimersStopped(run) && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	eq(t, runTimersStopped(run), true, "the settled run stopped its timers")
	eq(t, len(run.steps), 1, "no checkpoint turn")

	blockingRunner(t)
	late := fleet.beginRun("single", "scout", "t", "/work")
	late.setLaunchOptions(120, 0, "")
	startAsyncRunOn(late, "/work", &AgentConfig{Name: "scout"}, "t", "")
	waitState(t, late, stateFailed)
	got := waitNotices(t, notices, 2)
	if !strings.Contains(got[1].content, "Background task failed: **scout**\n\nSubagent timed out after 120ms.") {
		t.Errorf("the timeout notice: %q", got[1].content)
	}
	eq(t, got[1].display, true, "a failure is displayed")
}

// runTimersStopped reads the run's timer state under its lock (the run goroutine writes it).
func runTimersStopped(run *runRecord) bool {
	run.ctrlMu.Lock()
	defer run.ctrlMu.Unlock()
	return run.deadlineStopped
}

// At the deadline checkpoint the runtime stops the child's kcode-shell jobs
// itself (over the child link) before steering the child, and a handoff the
// child returns in time is preserved as the run's completed answer/notification
// instead of being lost to the fallback timeout.
func TestCheckpointStopsChildTasksBeforeSteerAndPreservesHandoff(t *testing.T) {
	fleet.reset()
	t.Cleanup(fleet.reset)
	notices := captureCompletions(t)
	oldParent := parentSessionIDFor()
	setParentSessionID("checkpoint-parent")
	t.Cleanup(func() { setParentSessionID(oldParent) })
	oldWait, oldTransport := childStopAllWait, childStopAllTransportLimit
	childStopAllWait, childStopAllTransportLimit = 500*time.Millisecond, time.Second
	t.Cleanup(func() {
		childStopAllWait, childStopAllTransportLimit = oldWait, oldTransport
	})

	var mu sync.Mutex
	var order []string
	record := func(what string) {
		mu.Lock()
		order = append(order, what)
		mu.Unlock()
	}
	var steered string
	steerCh := make(chan string, 1)
	oldRunChild := runChild
	t.Cleanup(func() { runChild = oldRunChild })
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
		if req.OnSteerer != nil {
			req.OnSteerer(fakeSteerer{steerCh})
		}
		select {
		case msg := <-steerCh:
			record("steer")
			mu.Lock()
			steered = msg
			mu.Unlock()
			return childResult{
				Stdout:  "Handoff: changed files: a.go\nbuild/test state: passing\nremaining work: none\ncommit/PR state: none",
				Session: req.SessionID,
			}, nil
		case <-done:
			return childResult{}, errCancelled
		}
	}

	run := fleet.beginRun("single", "scout", "t", "/work")
	run.setLaunchOptions(2_200, 1_200, "")
	startAsyncRunOn(run, "/work", &AgentConfig{Name: "scout"}, "t", "")
	waitState(t, run, stateRunning)
	childID := ""
	deadline := time.Now().Add(500 * time.Millisecond)
	for childID == "" && time.Now().Before(deadline) {
		childID = run.runningChildSession()
		time.Sleep(2 * time.Millisecond)
	}
	if childID == "" {
		t.Fatal("run never pinned a child session id")
	}
	childSess, err := link.StartSession(childID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(childSess.Stop)
	off := childSess.OnOperation(bgStopAllOperation, func(string, map[string]any) (any, error) {
		record("stop")
		return map[string]any{"stopped": 1, "known": true}, nil
	})
	t.Cleanup(off)

	got := waitNotices(t, notices, 1)
	if state := run.state(); state != stateComplete {
		t.Fatalf("run state = %s, want complete with preserved handoff", state)
	}
	mu.Lock()
	gotOrder, gotSteered := append([]string(nil), order...), steered
	mu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "stop" || gotOrder[1] != "steer" {
		t.Fatalf("checkpoint order = %v, want [stop steer]", gotOrder)
	}
	for _, want := range []string{"NO further tool calls", "changed files, build/test state, remaining work, and commit/PR state"} {
		if !strings.Contains(gotSteered, want) {
			t.Errorf("checkpoint steer %q is missing %q", gotSteered, want)
		}
	}
	if len(got) == 0 || !strings.Contains(got[0].content, "Handoff: changed files: a.go") {
		t.Fatalf("completion notification lost the handoff: %v", got)
	}
}

// If the child ignores the checkpoint steer, the hard deadline still ends the
// run as a timeout after the configured deadline.
func TestDeadlineCheckpointFallsBackToHardTimeoutWhenChildIgnoresSteer(t *testing.T) {
	fleet.reset()
	t.Cleanup(fleet.reset)
	blockingRunner(t)
	run := fleet.beginRun("single", "scout", "t", "/work")
	run.setLaunchOptions(1_100, 100, "") // checkpoint at 1s, hard deadline at 1.1s
	start := time.Now()
	_, _, err := runAgent(nil, "/work", &AgentConfig{Name: "scout"}, "t", "", run)
	if err == nil || err.Error() != "Subagent timed out after 1100ms." {
		t.Fatalf("error = %v, want hard-deadline timeout", err)
	}
	if run.state() != stateFailed || !run.didTimeout() {
		t.Fatalf("state = %s didTimeout=%v, want failed timeout", run.state(), run.didTimeout())
	}
	if elapsed := time.Since(start); elapsed < time.Second {
		t.Fatalf("deadline fired too early: %v", elapsed)
	}
	select {
	case msg := <-steeredMessages:
		if !strings.Contains(msg, "NO further tool calls") {
			t.Errorf("checkpoint steer missing no-tool instruction: %q", msg)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("checkpoint steer was not sent before the fallback timeout")
	}
}

func TestDeadlineHandoffReturnedRequiresANormalAnswer(t *testing.T) {
	last := rpcAssistant{StopReason: "stop"}
	if !deadlineHandoffReturned(true, nil, "handoff", last) {
		t.Fatal("a normal answer returned at the deadline was not preserved")
	}
	for _, c := range []struct {
		timedOut bool
		err      error
		answer   string
		reason   string
	}{
		{timedOut: false, answer: "handoff", reason: "stop"},
		{timedOut: true, err: errors.New("prompt failed"), answer: "handoff", reason: "stop"},
		{timedOut: true, answer: "", reason: "stop"},
		{timedOut: true, answer: "partial", reason: stopReasonAborted},
		{timedOut: true, answer: "partial", reason: stopReasonError},
		{timedOut: true, answer: "partial", reason: stopReasonLength},
	} {
		last.StopReason = c.reason
		if deadlineHandoffReturned(c.timedOut, c.err, c.answer, last) {
			t.Errorf("deadlineHandoffReturned(%v, %v, %q, %q) = true, want false", c.timedOut, c.err, c.answer, c.reason)
		}
	}
}
