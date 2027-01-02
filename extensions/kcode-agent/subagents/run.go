package pi_subagents

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// Running a subagent is an addition of the Go port. New runs create an SDK child
// session (sdkrun.go); the legacy childRequest/argv helpers remain for the test
// runner seam and the v1 sidecar compatibility path. The answer is the run's last
// assistant message and the child session is disposed once the run settles.

const (
	// maxChildren is the original's MAX_CONCURRENCY: no more children run at once, whatever the model asks for in one turn.
	maxChildren = 4
	// defaultMaxDepth is the original's DEFAULT_SUBAGENT_MAX_DEPTH; PI_SUBAGENT_MAX_DEPTH changes it, as in the original.
	defaultMaxDepth = 2
	// The original's DEFAULT_MAX_OUTPUT: the answer a child gives back is cut to this, with its marker.
	outputMaxBytes = 200 * 1024
	outputMaxLines = 5000
	// stderrTail is how much of a child's stderr is kept to explain a failure.
	stderrTail = 8 * 1024
)

// childRequest is the legacy/test child runner request: the program, its arguments, what it reads on stdin, where it
// runs and its environment. SDK runs use launchSpec instead. OnOutput (optional) is called with the answer so far;
// OnSteerer (optional) is called with the child's steer channel while it runs.
type childRequest struct {
	Bin             string
	Args            []string
	Stdin           string
	Cwd             string
	Env             []string
	SessionID       string // the pinned child session id: the parent link's bg-tasks query names it
	BackgroundTasks bool   // whether the child's effective tools can start kcode-shell jobs
	OnOutput        func(stdout string)
	OnSteerer       func(steerer childSteerer)
}

// childResult is what a child gave back: its answer (stdout, bounded), the end of its stderr, its exit code and, when it
// has one, its session file.
type childResult struct {
	Stdout  string
	Stderr  string
	Exit    int
	Session string
}

var errCancelled = errors.New("cancelled")

// childSteerer is a running child's steer channel (rpc.go): the steer command joins a message to the child's running
// turn without interrupting it, which is what the parent link's steer op used to ask the child's extension to do.
type childSteerer interface {
	Steer(message string) error
}

// runChild is the legacy/test runner seam: nil in production, where every new run uses
// the SDK ctx.CreateAgentSession backend. Package tests replace it with a fake child.
var runChild func(done <-chan struct{}, req childRequest) (childResult, error)

// headWriter keeps the first max bytes and counts the whole stream.
type headWriter struct {
	mu    sync.Mutex
	max   int
	head  []byte
	total int
	lines int
}

func (w *headWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.total += len(p)
	w.lines += bytes.Count(p, []byte{'\n'})
	if room := w.max - len(w.head); room > 0 {
		if room > len(p) {
			room = len(p)
		}
		w.head = append(w.head, p[:room]...)
	}
	w.mu.Unlock()
	return len(p), nil
}

// text is the answer, cut as the original's truncateOutput cuts it (first lines, then bytes, then its marker).
func (w *headWriter) text() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	lines := w.lines + 1
	if w.total <= w.max && lines <= outputMaxLines {
		return strings.TrimSpace(string(w.head))
	}
	kept := string(w.head)
	if parts := strings.SplitN(kept, "\n", outputMaxLines+1); len(parts) > outputMaxLines {
		kept = strings.Join(parts[:outputMaxLines], "\n")
	}
	for len(kept) > 0 { // a character cut by the byte bound is dropped whole
		if r, size := utf8.DecodeLastRuneInString(kept); r != utf8.RuneError || size > 1 {
			break
		}
		kept = kept[:len(kept)-1]
	}
	marker := fmt.Sprintf("[TRUNCATED: showing first %d of %d lines, %s of %s]\n", strings.Count(kept, "\n")+1, lines, formatBytes(len(kept)), formatBytes(w.total))
	return marker + kept
}

// formatBytes is the original's.
func formatBytes(n int) string {
	switch {
	case n < 1024:
		return fmt.Sprintf("%dB", n)
	case n < 1024*1024:
		return jsToFixed(float64(n)/1024, 1) + "KB"
	}
	return jsToFixed(float64(n)/(1024*1024), 1) + "MB"
}

// tailWriter keeps the last max bytes.
type tailWriter struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.buf = append(w.buf, p...)
	if len(w.buf) > w.max {
		w.buf = append([]byte(nil), w.buf[len(w.buf)-w.max:]...)
	}
	w.mu.Unlock()
	return len(p), nil
}

func (w *tailWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.ToValidUTF8(string(w.buf), "")
}

// pigBinary finds the pig to start: PIG_SUBAGENT_PIG_BINARY, the pig that runs this extension (PIG_HARNESS_BINARY, set by
// the host for an extension process), the pig next to this program, then PATH.
func pigBinary() string {
	for _, k := range []string{"PIG_SUBAGENT_PIG_BINARY", "PIG_HARNESS_BINARY"} {
		if b := strings.TrimSpace(os.Getenv(k)); b != "" {
			return b
		}
	}
	if self, err := os.Executable(); err == nil {
		if c := filepath.Join(filepath.Dir(self), "pig"); fileExists(c) {
			return c
		}
	}
	if p, err := exec.LookPath("pig"); err == nil {
		return p
	}
	return "pig"
}

func fileExists(p string) bool { st, err := os.Stat(p); return err == nil && !st.IsDir() }

// thinkingLevels are the levels a child's thinking may take.
var thinkingLevels = map[string]bool{"off": true, "minimal": true, "low": true, "medium": true, "high": true, "xhigh": true, "max": true}

// thinkingLevelFor is the child's thinking level for the views: the agent's
// `thinking`, which the parent's launch-time `thinking` parameter overrides
// before the run starts (extension.go).
func thinkingLevelFor(a *AgentConfig) string {
	if t, ok := a.Thinking.(string); ok && thinkingLevels[t] {
		return t
	}
	return ""
}

// childCompletionContract is appended to every child's system prompt: the
// child verifies its background tasks are killed before it completes, and
// the parent's completion notice waits for exactly that (childtasks.go).
const childCompletionContract = "Before you complete, verify that every background task you started has been killed: " +
	"list your background tasks and stop any that are still running. Never finish while a background task is still running."

// buildChildArgs is the child's command line: the model the two tiers resolved
// to (model.go; "" means pig's own default), plus what the agent definition
// pins (thinking, tools, system prompt, extensions). The tools are the
// parent session's active tools when the launch captured them — the child
// has exactly the tools the parent agent has — falling back to the
// definition's own, and with neither no flag (pig's default set). Without
// `extensions` the child discovers extensions as the original's background
// child (its own process) does: a model provider (and its login) comes from
// one. The task is not an argument: it travels on stdin (childPrompt). The
// mode is not an argument either: rpcChild gives the argv to rpcclient,
// which runs the child with `--mode rpc`, and paneArgs turns the same argv
// into an interactive one.
func buildChildArgs(a *AgentConfig, model string, parentTools []string) []string {
	args := []string{}
	if model != "" {
		args = append(args, "--model", model)
	}
	switch t := a.Thinking.(type) {
	case string:
		args = append(args, "--thinking", t)
	case bool:
		if !t {
			args = append(args, "--thinking", "off")
		}
	}
	if tools := effectiveTools(a, parentTools); tools != nil {
		args = append(args, "--tools", strings.Join(tools, ","))
	}
	// The completion contract rides the system prompt: the agent's own text
	// first — its replace/append mode intact — and the contract always, so
	// every child is told to kill its background tasks before it completes
	// (childtasks.go waits for exactly that before the parent is notified).
	prompt := jsTrim(a.SystemPrompt)
	switch {
	case prompt == "":
		args = append(args, "--append-system-prompt", childCompletionContract)
	case a.SystemPromptMode == "append":
		args = append(args, "--append-system-prompt", prompt+"\n\n"+childCompletionContract)
	default: // replace: the definition's whole prompt, the contract at its end
		args = append(args, "--system-prompt", prompt+"\n\n"+childCompletionContract)
	}
	exts := a.SubagentOnlyExtensions
	if a.Extensions != nil {
		args = append(args, "--no-extensions")
		exts = append(slices.Clone(a.Extensions), exts...)
	}
	seen := map[string]bool{}
	for _, e := range exts {
		if !seen[e] {
			seen[e] = true
			args = append(args, "--extension", e)
		}
	}
	return args
}

// noExtensionsWarning is the original's warning for an empty `extensions` list, or "".
func noExtensionsWarning(a *AgentConfig) string {
	if a.Extensions == nil || len(a.Extensions) > 0 {
		return ""
	}
	return fmt.Sprintf(`extensions: [] override for agent '%s' disables ALL ambient extensions for this child (not just "adds nothing"), `+
		"including any model-provider extension needed to resolve a provider-qualified model. "+
		"List the extensions this child actually needs instead of an empty array.", a.Name)
}

// childPrompt is the message a child gets on stdin: the original prompts its children with "Task: <task>". On stdin
// nothing of the task is read as an option or a file to attach, and its length is not bounded by the argument limit.
func childPrompt(task string) string { return "Task: " + task }

// childEnv is this process's environment without the host's internals for this extension (its socket, packed cell and
// harness argument file are not the child's), and with who the child is: a subagent, how deep, which agent, and which
// session delegated it (parent.go's PIG_PARENT_SESSION).
func childEnv(base []string, depth int, role string) []string {
	return childEnvFor(parentSessionIDFor(), base, depth, role)
}

// childEnvFor is childEnv with an explicit immediate parent session id (the runtime's
// session-instance state, not a package global).
func childEnvFor(parentID string, base []string, depth int, role string) []string {
	out := []string{}
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		switch {
		case strings.HasPrefix(k, "PIG_EXT_"), strings.HasPrefix(k, "PIG_HARNESS_"), k == "PIG_SUBAGENT", k == "PIG_SUBAGENT_DEPTH", k == "PIG_AGENT_ROLE", k == "PIG_PARENT_SESSION":
			continue
		}
		out = append(out, kv)
	}
	if id := parentID; id != "" {
		out = append(out, "PIG_PARENT_SESSION="+id)
	}
	return append(out, "PIG_SUBAGENT=1", "PIG_SUBAGENT_DEPTH="+strconv.Itoa(depth+1), "PIG_AGENT_ROLE="+role)
}

func nonNegativeInt(s string) (int, bool) {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	return n, err == nil && n >= 0
}

// subagentDepth is how deep this process is (PIG_SUBAGENT_DEPTH; a child of another subagent extension, PIG_SUBAGENT
// alone, counts as 1) and how deep children may go (PI_SUBAGENT_MAX_DEPTH, else the original's default).
func subagentDepth(getenv func(string) string) (depth, max int) {
	if n, ok := nonNegativeInt(getenv("PIG_SUBAGENT_DEPTH")); ok {
		depth = n
	} else if getenv("PIG_SUBAGENT") != "" {
		depth = 1
	}
	max = defaultMaxDepth
	if n, ok := nonNegativeInt(getenv("PI_SUBAGENT_MAX_DEPTH")); ok {
		max = n
	}
	return depth, max
}

// nestedBlocked is the original's refusal at the maximum depth, or "".
func nestedBlocked(getenv func(string) string) string {
	depth, max := subagentDepth(getenv)
	if depth < max {
		return ""
	}
	return nestedBlockedText(depth, max)
}

func nestedBlockedText(depth, max int) string {
	return fmt.Sprintf("Nested subagent call blocked (depth=%d, max=%d). You are running at the maximum subagent nesting depth. Complete your current task directly without delegating to further subagents.", depth, max)
}

// resolveRunCwd is the original's resolveRequestedCwd and preflightLaunchCwd: a relative cwd is the session's, and a
// missing one, or a file, is refused before any child starts.
func resolveRunCwd(base, requested string) (string, error) {
	if requested == "" {
		return base, nil
	}
	effective := filepath.Clean(requested)
	if !filepath.IsAbs(effective) {
		effective = filepath.Join(base, requested)
	}
	resolution := ""
	if requested != effective {
		resolution = "\n(resolved from " + marshalJSON(requested, "") + ")"
	}
	st, err := os.Stat(effective)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("Subagent launch aborted: cwd does not exist: %s%s", effective, resolution)
	case err != nil:
		return "", fmt.Errorf("Subagent launch aborted: cwd could not be accessed: %s%s\n%s", effective, resolution, err.Error())
	case !st.IsDir():
		return "", fmt.Errorf("Subagent launch aborted: cwd is not a directory: %s%s", effective, resolution)
	}
	return effective, nil
}

// eitherDone closes when a or b closes (nil when both are nil); stop releases its watcher.
func eitherDone(a, b <-chan struct{}) (<-chan struct{}, func()) {
	switch {
	case a == nil:
		return b, func() {}
	case b == nil:
		return a, func() {}
	}
	out, stop := make(chan struct{}), make(chan struct{})
	go func() {
		select {
		case <-a:
		case <-b:
		case <-stop:
			return
		}
		close(out)
	}()
	var once sync.Once
	return out, func() { once.Do(func() { close(stop) }) }
}

// childSlots is the default runtime's concurrency semaphore (extension instances own
// their own in subagentRuntime.slots; this alias keeps package tests and the legacy
// path using the default runtime).
var childSlots = make(chan struct{}, maxChildren)

// childExit is a child that ended with a non-zero code.
type childExit struct {
	agent  string
	code   int
	detail string
}

func (e *childExit) Error() string {
	return fmt.Sprintf("%s exited with code %d: %s", e.agent, e.code, e.detail)
}

// runAgent runs one child on the default runtime for package tests and the legacy path.
func runAgent(done <-chan struct{}, cwd string, a *AgentConfig, task, model string, parents ...*runRecord) (string, *stepRecord, error) {
	return defaultRuntime.runAgent(done, cwd, a, task, model, parents...)
}

// runAgent runs one child. With a parent run (one a caller registered) the child is that run's next step;
// without one it is its own single run. The registry feeds the fleet inspector and the async agents view, and the run's
// control channel stops, interrupts and steers the child (async.go).
func (rt *subagentRuntime) runAgent(done <-chan struct{}, cwd string, a *AgentConfig, task, model string, parents ...*runRecord) (string, *stepRecord, error) {
	var run *runRecord
	if len(parents) > 0 && parents[0] != nil {
		run = parents[0]
	} else {
		run = rt.fleet.beginRun("single", a.Name, task, cwd)
	}
	run.armDeadline()        // the call's timeoutMs: the deadline kills this run's child when it passes
	defer run.stopDeadline() // and a run that settles keeps no timer
	st := run.addStep(a.Name, task, thinkingLevelFor(a))
	depth := rt.depthForChild()
	parentTools := run.getParentTools() // the parent session's active tools: the child gets exactly them (runopts.go)
	// The record keeps the task as the call wrote it; only the child's prompt carries the original's output-path
	// instruction (runopts.go), as the original keeps its authoredTask apart from the effective prompt.
	dir := rt.childSessionDirFor()
	id, sessionPath, fork := "", "", false
	if dir != "" {
		if fid := run.getForkID(); fid != "" {
			// `context: "fork"`: the launch continues the branch forkParentSession created in dir (fork.go)
			id = fid
			sessionPath = run.getForkSessionFile()
			fork = true
		} else {
			id = uuidV4()
		}
	}
	modelRef, modelObj := run.getResolvedModel()
	if modelRef == nil && model != "" {
		if ref, ok := parseModelRef(model); ok {
			modelRef = &ref
			if ctx, ok := rt.context(); ok {
				modelObj = modelObject(ctx, ref)
			}
			run.setResolvedModel(modelRef, modelObj)
		}
	}
	spec := buildLaunchSpec(a, modelRef, parentTools, cwd, dir, id, sessionPath, fork)
	prompt := childPrompt(injectSingleOutputInstruction(task, run.outputFile(), cwd, a, parentTools))
	req := childRequest{Bin: pigBinary(), Args: spec.legacyArgs(), Stdin: prompt, Cwd: cwd,
		Env: childEnvFor(rt.parentSessionIDFor(), os.Environ(), depth, a.Name), SessionID: id,
		BackgroundTasks: spec.BackgroundTasks}
	run.setLaunchSpec(spec)
	run.setLaunch(req, dir, id)
	merged, stop := eitherDone(done, run.currentDone())
	defer stop()
	run.beginSteerPump() // this goroutine owns the run's turns
	out, err := runStep(merged, run, st, req)
	drainSteers(run) // queued steer messages run as further turns; the run settles there
	return out, st, err
}

// runStep holds a child slot for one step and records its outcome.
func runStep(done <-chan struct{}, run *runRecord, st *stepRecord, req childRequest) (string, error) {
	req.OnOutput = st.touchLive
	req.OnSteerer = run.setSteerer // a steer joins this child's running turn while it runs, and only then
	defer run.setSteerer(nil)      // the channel dies with the child, so a later steer cannot reach a dead one
	if _, dir, id := run.getLaunch(); dir != "" {
		st.pinSession(dir, id)
	}
	slots := run.ownerRuntime().slots
	if slots == nil {
		slots = childSlots
	}
	select {
	case slots <- struct{}{}:
	case <-done:
		if run.didTimeout() { // the deadline fired while the step waited for a slot: it failed, it was not cancelled
			message := run.timeoutMessage()
			st.finish(stateFailed, "", message, "", 0)
			return "", errors.New(message)
		}
		st.finish(run.terminatedState(), "", fmt.Sprintf("%s was cancelled", st.agent), "", 0)
		return "", fmt.Errorf("%s was cancelled", st.agent)
	}
	defer func() { <-slots }()
	owner := run.ownerFleet()
	st.begin()
	owner.changed()
	defer owner.changed()
	outputPath := run.outputFile()
	snapshot := captureOutputSnapshot(outputPath) // a file the child writes itself is read back, not overwritten
	var res childResult
	var err error
	// A run's owning runtime may carry an instance-local test runner so
	// parallel or lingering runs from another extension instance never cross
	// the legacy package-global runChild seam. Production leaves both nil and
	// uses the SDK child backend.
	runner := run.ownerRuntime().childRunner
	if runner == nil {
		runner = runChild
	}
	if runner != nil {
		res, err = runner(done, req)
	} else {
		res, err = runSDKChild(done, run, st, req)
	}
	session := res.Session
	if session == "" {
		if f := run.getSessionFile(); f != "" {
			session = f
		} else if run.sessionID != "" {
			session = sessionFile(run.sessionDir, run.sessionID)
		}
	}
	switch {
	case errors.Is(err, errCancelled) && run.didTimeout():
		// the run's deadline: the original's terminal timeout, not a cancellation
		message := run.timeoutMessage()
		st.finish(stateFailed, res.Stdout, message, session, 0)
		return res.Stdout, errors.New(message)
	case errors.Is(err, errCancelled):
		st.finish(run.terminatedState(), res.Stdout, fmt.Sprintf("%s was cancelled", st.agent), session, 0)
		return res.Stdout, fmt.Errorf("%s was cancelled", st.agent)
	case err != nil:
		st.finish(stateFailed, "", fmt.Sprintf("could not start %s: %v", st.agent, err), session, 0)
		return "", fmt.Errorf("could not start %s: %w", st.agent, err)
	case res.Exit != 0:
		detail := res.Stderr
		if detail == "" {
			detail = res.Stdout
		}
		st.finish(stateFailed, res.Stdout, (&childExit{agent: st.agent, code: res.Exit, detail: detail}).Error(), session, res.Exit)
		return res.Stdout, &childExit{agent: st.agent, code: res.Exit, detail: detail}
	}
	answer := persistOutput(outputPath, res.Stdout, snapshot, res.Exit, run.outputMode())
	st.finish(stateComplete, answer, "", session, res.Exit)
	return answer, nil
}
