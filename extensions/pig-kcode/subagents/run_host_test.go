package pi_subagents_test

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	sub "github.com/xoviat/pig-kcode/subagents"
)

// skipPanesOnWindows skips a test that asserts a child ran in a Herdr pane: panesEnabled never enables panes on Windows
// (the README says so), so such a test cannot pass there however the fake herdr-core behaves.
func skipPanesOnWindows(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Herdr panes are never enabled on Windows")
	}
}

// skipRexPanesOnWindows is skipPanesOnWindows for Rex: rexPanesEnabled never enables Rex panes on Windows either (the
// child starts through /bin/sh), so a tool-level test asserting a Rex pane cannot pass there.
func skipRexPanesOnWindows(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Rex panes are never enabled on Windows")
	}
}

// The running addition through the host boundary (review rev-port-popular-5): the tool and the command with a fake
// child runner (export_test.go).

var (
	eq           = sub.Eq
	writeFile    = sub.WriteFile
	tmp          = sub.Tmp
	agentMD      = sub.AgentMD
	withTempHome = sub.WithTempHome
	New          = sub.New
)

func fakeChildren(t *testing.T, outputs map[string]string) *[]sub.ChildRequest {
	t.Helper()
	var mu sync.Mutex
	var got []sub.ChildRequest
	sub.SetRunChild(t, func(done <-chan struct{}, req sub.ChildRequest) (sub.ChildResult, error) {
		mu.Lock()
		got = append(got, req)
		mu.Unlock()
		task := strings.TrimPrefix(req.Stdin, "Task: ")
		for k, v := range outputs {
			if strings.Contains(task, k) {
				return sub.ChildResult{Stdout: v}, nil
			}
		}
		return sub.ChildResult{Stdout: "ok"}, nil
	})
	return &got
}

func TestNestedCallsAreBlockedBeforeAnyChild(t *testing.T) {
	calls := fakeChildren(t, nil)
	t.Setenv("PIG_SUBAGENT_DEPTH", "2")
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	writeFile(t, filepath.Join(cwd, ".pi", "chains", "c.chain.md"), "---\nname: c\ndescription: C\n---\n\n## helper\n\nGo\n")
	h := StartHost(t, New(), HostOptions{Cwd: cwd})
	_, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "t"})
	if !strings.HasPrefix(failure, "Nested subagent call blocked (depth=2, max=2).") {
		t.Errorf("tool: %q", failure)
	}
	h.Command("run-chain", "c go")
	notes := h.CallsTo("ui.notify")
	if len(notes) == 0 || !strings.HasPrefix(fmt.Sprint(notes[len(notes)-1].Args["message"]), "Nested subagent call blocked") {
		t.Errorf("command: %v", notes)
	}
	eq(t, len(*calls), 0, "no child started")
}

func TestSingleRunThroughTheTool(t *testing.T) {
	calls := fakeChildren(t, map[string]string{"build": "built it"})
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), "---\nname: helper\ndescription: Helps\nthinking: high\n---\n\nYou help.\n")
	writeFile(t, filepath.Join(cwd, "sub", "x"), "")
	home := withTempHome(t)
	writeFile(t, filepath.Join(home, ".pi", "agent", "agents", "mine.md"), agentMD("mine", "Mine", "Mine."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	// the reasoning tier's model comes from the pig-whoami config (model.go)
	t.Setenv("PIG_HOME", filepath.Join(home, "pighome"))
	writeFile(t, filepath.Join(home, "pighome", "agent", "extensions", "pig-whoami", "config.json"), `{"reasoningModel": "p/mimo"}`)
	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "build", "cwd": "sub", "model": "reasoning"})
	eq(t, failure, "", "failure")
	if !strings.Contains(string(raw), "Async: helper [run-") {
		t.Errorf("receipt %s", raw)
	}
	sub.WaitForRunsToSettle()
	req := (*calls)[0]
	eq(t, req.Cwd, filepath.Join(cwd, "sub"), "a relative cwd is the session's")
	eq(t, req.Args[:2], []string{"--model", "p/mimo"}, "the configured reasoning model")
	eq(t, req.Stdin, "Task: build", "stdin")

	_, failure = h.Tool("subagent", map[string]any{"agent": "helper", "task": "t", "cwd": "nope"})
	if !strings.HasPrefix(failure, "Subagent launch aborted: cwd does not exist: ") {
		t.Errorf("bad cwd: %q", failure)
	}
	_, failure = h.Tool("subagent", map[string]any{"agent": "mine", "task": "t", "agentScope": "project"})
	if !strings.HasPrefix(failure, "Unknown agent 'mine'") {
		t.Errorf("agentScope: %q", failure)
	}
	_, failure = h.Tool("subagent", map[string]any{"agent": "mine", "task": "t", "agentScope": "user"})
	eq(t, failure, "", "a user agent in user scope")
	sub.WaitForRunsToSettle()
	eq(t, len(*calls), 2, "children")
}

func TestChainThroughTheCommand(t *testing.T) {
	calls := fakeChildren(t, map[string]string{"the request": "step one", "step one": "step two"})
	cwd := tmp(t)
	withTempHome(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "a.md"), agentMD("a", "A", "A."))
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "b.md"), agentMD("b", "B", "B."))
	writeFile(t, filepath.Join(cwd, ".pi", "chains", "ab.chain.md"), "---\nname: ab\ndescription: AB\n---\n\n## a\n\n{task}\n\n## b\n\n{previous}\n")
	h := StartHost(t, New(), HostOptions{Cwd: cwd})
	eq(t, h.Command("run-chain", "  ab   the request  "), "", "command")
	eq(t, len(*calls), 2, "children")
	eq(t, (*calls)[0].Stdin, "Task: the request", "first step")
	eq(t, (*calls)[1].Stdin, "Task: step one", "second step")
	notes := h.CallsTo("ui.notify")
	eq(t, fmt.Sprint(notes[len(notes)-1].Args["message"]), "step two", "the chain's answer")
}

// argsAfter is the n args from the first occurrence of flag: the child's session args ride last (sessionArgs appends
// after every built flag), so assertions on the built flags anchor at the flag, not at the end of the list.
func argsAfter(args []string, flag string, n int) []string {
	for i, a := range args {
		if a == flag {
			if i+n > len(args) {
				return args[i:]
			}
			return args[i : i+n]
		}
	}
	return nil
}

func TestExtensionsThroughTheTool(t *testing.T) {
	calls := fakeChildren(t, nil)
	cwd := tmp(t)
	home := withTempHome(t)
	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"defaultExtensions": ["/provider.ts"]}}`)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "def.md"), agentMD("def", "Def", "Def."))
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "none.md"), "---\nname: none\ndescription: None\nextensions:\nsubagentOnlyExtensions: /child.ts\n---\n")
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	_, failure := h.Tool("subagent", map[string]any{"agent": "def", "task": "t"})
	eq(t, failure, "", "failure")
	sub.WaitForRunsToSettle()
	args := (*calls)[0].Args
	eq(t, argsAfter(args, "--no-extensions", 3), []string{"--no-extensions", "--extension", "/provider.ts"}, "the settings default")

	_, failure = h.Tool("subagent", map[string]any{"agent": "none", "task": "t"})
	eq(t, failure, "", "failure")
	sub.WaitForRunsToSettle()
	args = (*calls)[1].Args
	eq(t, argsAfter(args, "--no-extensions", 3), []string{"--no-extensions", "--extension", "/child.ts"}, "the agent's own empty list, plus child-only")
	notes := h.CallsTo("ui.notify")
	if len(notes) != 1 || notes[0].Args["level"] != "warning" || !strings.HasPrefix(fmt.Sprint(notes[0].Args["message"]), "extensions: [] override for agent 'none'") {
		t.Errorf("warning: %v", notes)
	}

	raw, failure := h.Tool("subagent", map[string]any{"action": "get", "agent": "def"})
	eq(t, failure, "", "get")
	if !strings.Contains(string(raw), `Extensions: /provider.ts`) {
		t.Errorf("get shows the default: %s", raw)
	}

	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"defaultExtensions": [1]}}`)
	_, failure = h.Tool("subagent", map[string]any{"agent": "def", "task": "t"})
	if !strings.Contains(failure, "have invalid 'defaultExtensions'") {
		t.Errorf("invalid settings: %q", failure)
	}
	eq(t, len(*calls), 2, "no child for invalid settings")
}

// The model through the tool: the two tiers only (model.go). The agent's frontmatter names a tier, a per-call `model`
// wins over it, the default tier spawns with pig's own default model, and the reasoning tier with the model the
// pig-whoami config names. A settings file can no longer name a model (models_test.go).
func TestModelTiersThroughTheTool(t *testing.T) {
	calls := fakeChildren(t, nil)
	cwd := tmp(t)
	home := withTempHome(t)
	t.Setenv("PIG_HOME", filepath.Join(home, "pighome"))
	writeFile(t, filepath.Join(home, "pighome", "agent", "extensions", "pig-whoami", "config.json"), `{"reasoningModel": "p/mimo"}`)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "def.md"), "---\nname: def\ndescription: Def\nmodel: reasoning\n---\n\nYou help.\n")
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "other.md"), agentMD("other", "Other", "Other."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	_, failure := h.Tool("subagent", map[string]any{"agent": "def", "task": "t"})
	eq(t, failure, "", "failure")
	sub.WaitForRunsToSettle()
	eq(t, (*calls)[0].Args[:2], []string{"--model", "p/mimo"}, "the agent's reasoning tier spawns the configured model")

	_, failure = h.Tool("subagent", map[string]any{"agent": "def", "task": "t", "model": "default"})
	eq(t, failure, "", "failure")
	sub.WaitForRunsToSettle()
	if slices.Contains((*calls)[1].Args, "--model") {
		t.Errorf("the default tier spawns pig's default model: %v", (*calls)[1].Args)
	}

	_, failure = h.Tool("subagent", map[string]any{"agent": "other", "task": "t"})
	eq(t, failure, "", "failure")
	sub.WaitForRunsToSettle()
	if slices.Contains((*calls)[2].Args, "--model") {
		t.Errorf("an agent without a model is the default tier: %v", (*calls)[2].Args)
	}

	// an arbitrary model is refused before anything launches
	_, failure = h.Tool("subagent", map[string]any{"agent": "other", "task": "t", "model": "p/role"})
	eq(t, failure, `model must be "reasoning" or "default" (got "p/role").`, "a model that is not a tier")
	sub.WaitForRunsToSettle()
	eq(t, len(*calls), 3, "no child for a refused model")

	raw, failure := h.Tool("subagent", map[string]any{"action": "get", "agent": "def"})
	eq(t, failure, "", "get")
	if !strings.Contains(string(raw), `Model: reasoning`) {
		t.Errorf("get shows the tier: %s", raw)
	}
}

func TestSubagentToolPanes(t *testing.T) {
	skipPanesOnWindows(t)
	socket, fakeCalls := sub.StartPaneFake(t, "answer")
	t.Setenv("HC_TERMINAL_SOCKET", socket)
	t.Setenv("HC_TERMINAL_ID", "t1")
	hidden := fakeChildren(t, nil)
	cwd := tmp(t)
	home := withTempHome(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "scout.md"), agentMD("scout", "Scouts", "You scout."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	raw, failure := h.Tool("subagent", map[string]any{"agent": "scout", "task": "t"})
	eq(t, failure, "", "failure")
	eq(t, []any{fakeCalls("terminal.run"), len(*hidden), strings.Contains(string(raw), "ok")}, []any{0, 1, true}, "setting off: the hidden runner")

	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"herdrPanes": true}}`)
	raw, failure = h.Tool("subagent", map[string]any{"agent": "scout", "task": "t"})
	eq(t, failure, "", "failure")
	eq(t, []any{fakeCalls("terminal.run"), len(*hidden), strings.Contains(string(raw), "answer")}, []any{1, 1, true}, "setting on: a pane")
}

func TestSubagentToolRexPanes(t *testing.T) {
	skipRexPanesOnWindows(t)
	rexCalls := sub.StartRexFake(t, "answer")
	for k, v := range map[string]string{"HC_TERMINAL_SOCKET": "", "HC_TERMINAL_ID": "", "REX_SESSION": "session:s", "REX_BLOCK": "block:p", "REX_BIN_DIR": "/rex/bin"} {
		t.Setenv(k, v)
	}
	hidden := fakeChildren(t, nil)
	cwd := tmp(t)
	home := withTempHome(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "scout.md"), agentMD("scout", "Scouts", "You scout."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	raw, failure := h.Tool("subagent", map[string]any{"agent": "scout", "task": "t"})
	eq(t, failure, "", "failure")
	eq(t, []any{rexCalls("split"), len(*hidden), strings.Contains(string(raw), "ok")}, []any{0, 1, true}, "setting off: the hidden runner")

	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"rexPanes": true}}`)
	raw, failure = h.Tool("subagent", map[string]any{"agent": "scout", "task": "t"})
	eq(t, failure, "", "failure")
	eq(t, []any{rexCalls("split"), len(*hidden), strings.Contains(string(raw), "answer")}, []any{1, 1, true}, "setting on: a pane")
}

func TestChainPanes(t *testing.T) {
	skipPanesOnWindows(t)
	socket, fakeCalls := sub.StartPaneFake(t, "answer")
	t.Setenv("HC_TERMINAL_SOCKET", socket)
	t.Setenv("HC_TERMINAL_ID", "t1")
	hidden := fakeChildren(t, nil)
	cwd := tmp(t)
	home := withTempHome(t)
	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"herdrPanes": true}}`)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "a.md"), agentMD("a", "A", "A."))
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "b.md"), agentMD("b", "B", "B."))
	writeFile(t, filepath.Join(cwd, ".pi", "chains", "ab.chain.md"), "---\nname: ab\ndescription: AB\n---\n\n## a\n\n{task}\n\n## b\n\n{previous}\n")
	h := StartHost(t, New(), HostOptions{Cwd: cwd})
	eq(t, h.Command("run-chain", "ab the request"), "", "command")
	eq(t, []any{fakeCalls("terminal.run"), len(*hidden)}, []any{2, 0}, "two panes, no hidden child")
}

func TestPaneChildGetsTheParentSessionDir(t *testing.T) {
	skipPanesOnWindows(t)
	socket, _, params := sub.StartPaneFakeParams(t, "answer")
	t.Setenv("HC_TERMINAL_SOCKET", socket)
	t.Setenv("HC_TERMINAL_ID", "t1")
	cwd := tmp(t)
	sessions := tmp(t)
	home := withTempHome(t)
	writeFile(t, filepath.Join(home, ".pi", "agent", "settings.json"), `{"subagents": {"herdrPanes": true}}`)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "scout.md"), agentMD("scout", "Scouts", "You scout."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		switch method {
		case "getSessionFile":
			return map[string]any{"sessionFile": filepath.Join(sessions, "1_parent.jsonl")}, ""
		case "sessionRead":
			if args["method"] == "getSessionDir" {
				return sessions, ""
			}
		}
		return map[string]any{}, ""
	}})
	_, failure := h.Tool("subagent", map[string]any{"agent": "scout", "task": "t"})
	eq(t, failure, "", "failure")
	argv := params("terminal.run")[0]["argv"].([]any)
	i := -1
	for j, a := range argv {
		if a == "--session-dir" {
			i = j
		}
	}
	eq(t, i >= 0 && argv[i+1] == sessions, true, "--session-dir is the parent's session directory")
}

// `includeProgress` is honored: the launch's result carries the run's progress record — always the detached one now,
// because every run is a background run (the original's detach receipt) — and without the flag the compact result
// carries none (its foreground-result-size.test.ts).
func TestIncludeProgressIsHonored(t *testing.T) {
	fakeChildren(t, map[string]string{"build": "built it\nsecond line"})
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	h := StartHost(t, New(), HostOptions{Cwd: cwd})

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "build"})
	eq(t, failure, "", "run")
	if strings.Contains(string(raw), `"progress"`) {
		t.Errorf("no progress without the flag: %s", raw)
	}

	raw, failure = h.Tool("subagent", map[string]any{"agent": "helper", "task": "build", "includeProgress": true})
	eq(t, failure, "", "run with includeProgress")
	var result struct {
		Details struct {
			Progress []map[string]any `json:"progress"`
		} `json:"details"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("result %s: %v", raw, err)
	}
	if len(result.Details.Progress) != 1 {
		t.Fatalf("progress records: %s", raw)
	}
	rec := result.Details.Progress[0]
	eq(t, rec["agent"], "helper", "agent")
	eq(t, rec["status"], "detached", "the launch's record is detached (the original's detach receipt)")
	eq(t, rec["task"], "build", "task")
	eq(t, rec["recentOutput"], []any{}, "the detached child has produced nothing yet")

	_, failure = h.Tool("subagent", map[string]any{"agent": "helper", "task": "t", "includeProgress": "yes"})
	eq(t, failure, "includeProgress must be a boolean when provided.", "type")
}
