package pi_subagents

// The fleet's sidecar (sidecar.go): what a session writes of its runs and what a resumed session gets back. The
// registry is a package global, so every test here binds its own directory and leaves the registry empty.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// sidecarTestDir resets the registry, unbinds persistence and returns an empty session directory; the cleanup leaves
// the registry as it found it for the tests that share it.
func sidecarTestDir(t *testing.T) string {
	t.Helper()
	fleet.reset()
	fleet.bindPersist("", "")
	t.Cleanup(func() {
		fleet.reset()
		fleet.bindPersist("", "")
	})
	return tmp(t)
}

// sidecarRaw reads a session's sidecar as written.
func sidecarRaw(t *testing.T, dir, sessionID string) string {
	t.Helper()
	data, err := os.ReadFile(sidecarPath(dir, sessionID))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// liveRun is the registry's own record (a copy would not carry the control state these tests assert on).
func liveRun(t *testing.T, id string) *runRecord {
	t.Helper()
	r := fleet.findLive(id)
	if r == nil {
		t.Fatalf("run %s is not in the registry", id)
	}
	return r
}

func TestSidecarRoundTrip(t *testing.T) {
	dir := sidecarTestDir(t)
	fleet.bindPersist(dir, "s1")

	// a run as the session ran it: launched, going, finished with its launch spec and child session pinned
	run := fleet.beginRun("single", "delegate", "do it", "C:/work")
	run.setTurnNotice("Background task")
	run.setLaunchOptions(30_000, 0, "C:/work/answer.md")
	run.setOutputMode("file-only")
	st := run.addStep("delegate", "do it", "high")
	st.begin()
	spec := &launchSpec{
		Backend: "sdk", Agent: "delegate", Cwd: "C:/work", ThinkingLevel: "high",
		Tools: ptrStrings("read", "bash"), SystemPrompt: "You work.", SystemPromptMode: "replace",
		SessionDir: dir, SessionID: "child-1", SessionFile: filepath.Join(dir, "2026_child-1.jsonl"),
		BackgroundTasks: true,
	}
	run.setLaunchSpec(spec)
	run.setLaunch(childRequest{Bin: "pig", Cwd: "C:/work", SessionID: "child-1", BackgroundTasks: true}, dir, "child-1")
	st.pinSession(dir, "child-1")
	st.finish(stateComplete, "the answer", "", spec.SessionFile, 0)

	raw := sidecarRaw(t, dir, "s1")
	if strings.Contains(raw, `"env"`) {
		t.Errorf("the child's environment must never be written: %s", raw)
	}
	if strings.Contains(raw, `"child"`) || strings.Contains(raw, `--print`) {
		t.Errorf("sidecar v2 must persist the launch spec, not an argv: %s", raw)
	}
	for _, want := range []string{`"version": 2`, `"session": "s1"`, `"id": "run-1"`, `"state": "complete"`, `"output": "the answer"`, `"launch"`, `"systemPrompt": "You work."`} {
		if !strings.Contains(raw, want) {
			t.Errorf("sidecar is missing %s: %s", want, raw)
		}
	}

	fleet.reset()
	if !fleet.restore(dir, "s1") {
		t.Fatal("the sidecar did not restore")
	}
	r := liveRun(t, "run-1")
	eq(t, r.mode, "single", "mode")
	eq(t, r.name, "delegate", "name")
	eq(t, r.task, "do it", "task")
	eq(t, r.cwd, "C:/work", "cwd")
	eq(t, r.state(), stateComplete, "state")
	eq(t, len(r.steps), 1, "steps")
	eq(t, r.steps[0].output, "the answer", "output")
	eq(t, r.steps[0].session, spec.SessionFile, "child session")
	eq(t, r.turnNotice, "Background task", "turn notice")
	eq(t, r.outputFile(), "C:/work/answer.md", "resumed output path")
	eq(t, r.outputMode(), "file-only", "resumed output mode")
	got := r.launchSpec()
	if got == nil {
		t.Fatal("the launch spec was not restored")
	}
	eq(t, got.BackgroundTasks, true, "background-task completion capability")
	eq(t, got.SessionID, "child-1", "completion gate's child session id")
	eq(t, got.SessionFile, spec.SessionFile, "persisted session file")
	eq(t, got.SystemPrompt, "You work.", "system prompt")
	eq(t, *got.Tools, []string{"read", "bash"}, "tools")
	eq(t, r.resumable(), true, "a v2 run is resumable")

	// ids continue past the restored ones: the transcript's run-7 must not be reused
	eq(t, fleet.beginRun("single", "delegate", "again", "C:/work").id, "run-2", "next id")
}

func ptrStrings(values ...string) *[]string {
	out := append([]string{}, values...)
	return &out
}

func TestBackgroundTaskCapabilityRestoresFromLaunchArgs(t *testing.T) {
	for _, c := range []struct {
		args []string
		want bool
	}{
		{nil, true},
		{[]string{"--tools", "read,grep"}, false},
		{[]string{"--tools", ""}, false},
		{[]string{"--tools", "read,bash"}, true},
		{[]string{"--tools", "powershell"}, true},
	} {
		if got := backgroundTasksFromArgs(c.args); got != c.want {
			t.Errorf("backgroundTasksFromArgs(%v) = %v, want %v", c.args, got, c.want)
		}
	}
}

func TestSessionShutdownRecordsGoingRunsPaused(t *testing.T) {
	dir := sidecarTestDir(t)
	fleet.bindPersist(dir, "s1")

	run := fleet.beginRun("single", "delegate", "a long task", "C:/work")
	run.setLaunchSpec(&launchSpec{Backend: "sdk", Agent: "delegate", Cwd: "C:/work", SessionDir: dir, SessionID: "child-1", SessionFile: filepath.Join(dir, "c_child-1.jsonl")})
	run.setLaunch(childRequest{Cwd: "C:/work"}, dir, "child-1")
	st := run.addStep("delegate", "a long task", "")
	st.begin() // still going when the session ends

	fleet.finalizePersist()
	raw := sidecarRaw(t, dir, "s1")
	if !strings.Contains(raw, `"state": "paused"`) {
		t.Errorf("a run that had not finished must be recorded paused: %s", raw)
	}

	// stopAll's cancellation finishes the step after the snapshot; it must not rewrite the file as stopped
	st.finish(stateStopped, "", "delegate was cancelled", "", 0)
	if raw := sidecarRaw(t, dir, "s1"); strings.Contains(raw, `"stopped"`) {
		t.Errorf("the shutdown's cancellations overwrote the snapshot: %s", raw)
	}

	fleet.reset()
	if !fleet.restore(dir, "s1") {
		t.Fatal("the sidecar did not restore")
	}
	r := liveRun(t, "run-1")
	eq(t, r.state(), statePaused, "state")
	eq(t, r.isLive(), false, "a restored run is not live")
	eq(t, r.resumable(), true, "its child session can be revived")
	if r.steps[0].endedAt.IsZero() {
		t.Error("the paused step must end where the session did")
	}
}

func TestLegacyV1SidecarRestoresViewsButRefusesResume(t *testing.T) {
	dir := sidecarTestDir(t)
	writeFile(t, sidecarPath(dir, "s1"), `{
  "version": 1, "session": "s1", "next": 3,
  "runs": [{
    "id": "run-2", "mode": "single", "name": "delegate", "task": "old task", "cwd": "C:/work",
    "sessionDir": "C:/sessions", "sessionId": "child-2",
    "child": {"bin": "pig", "args": ["--print", "--session-dir", "C:/sessions", "--session-id", "child-2"], "stdin": "Task: old task", "cwd": "C:/work"},
    "steps": [{"agent": "delegate", "task": "old task", "state": "paused", "output": "old answer"}]
  }]
}`)
	if !fleet.restore(dir, "s1") {
		t.Fatal("the v1 sidecar did not restore for viewing")
	}
	r := liveRun(t, "run-2")
	eq(t, r.legacy, true, "the restored v1 run is legacy")
	eq(t, r.launchSpec() == nil, true, "a v1 run carries no launch spec")
	eq(t, r.resumable(), false, "a v1 run is not resumable")
	if text := statusRunText(r); !strings.Contains(text, "legacy RPC sidecar") {
		t.Errorf("status should say legacy resume is unavailable: %s", text)
	}
	_, err := actions["resume"].run(sdkContext(), map[string]any{"id": r.id, "message": "continue"})
	if err == nil || !strings.Contains(err.Error(), "legacy RPC sidecar") || !strings.Contains(err.Error(), "cannot be resumed") {
		t.Fatalf("legacy resume must be refused explicitly: %v", err)
	}
}

func TestRestoreIgnoresUnusableSidecars(t *testing.T) {
	dir := sidecarTestDir(t)

	fleet.reset()
	if fleet.restore(dir, "s1") {
		t.Error("no file restores nothing")
	}

	writeFile(t, sidecarPath(dir, "s1"), "{not json")
	fleet.reset()
	if fleet.restore(dir, "s1") {
		t.Error("a corrupt file restores nothing")
	}
	eq(t, len(fleet.snapshot()), 0, "no runs from a corrupt file")

	writeFile(t, sidecarPath(dir, "s1"), `{"version":2,"session":"another","next":1,"runs":[]}`)
	fleet.reset()
	if fleet.restore(dir, "s1") {
		t.Error("another session's file restores nothing")
	}

	// a record without a child step is dropped, but the ids it names still advance the counter
	writeFile(t, sidecarPath(dir, "s1"), `{"version":2,"session":"s1","next":3,"runs":[`+
		`{"id":"run-2","mode":"single","name":"x","task":"t","cwd":"c","launch":{},"steps":[]}]}`)
	fleet.reset()
	if fleet.restore(dir, "s1") {
		t.Error("a record with no child step has nothing to restore")
	}
	eq(t, fleet.beginRun("single", "x", "t", "c").id, "run-3", "the counter continues past the dropped record")
}
