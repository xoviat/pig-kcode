package pi_subagents

import (
	"errors"
	"strings"
	"testing"
)

// Running is an addition of the Go port, not a port of the original's runtime (which spawns Pi child sessions through
// its executor and scripted workflows): these tests are the port's own, written before the code.

func TestBuildChildArgs(t *testing.T) {
	a := &AgentConfig{Name: "helper", Thinking: "high", Tools: []string{"read", "grep"}, SystemPromptMode: "append", SystemPrompt: "You help."}
	// The task is not an argument (it travels on stdin: run_safety_test.go), and the model is what the two tiers
	// resolved to (model.go): "" is the default tier — pig's own default model, no --model flag.
	eq(t, buildChildArgs(a, "", nil), []string{"--thinking", "high", "--tools", "read,grep", "--append-system-prompt", "You help.\n\n" + childCompletionContract}, "append mode, default tier")
	a.SystemPromptMode = "replace"
	eq(t, buildChildArgs(a, "p/reasoning", nil), []string{"--model", "p/reasoning", "--thinking", "high", "--tools", "read,grep", "--system-prompt", "You help.\n\n" + childCompletionContract}, "replace mode, the configured reasoning model")
	eq(t, buildChildArgs(&AgentConfig{Name: "bare", SystemPromptMode: "replace", Thinking: false}, "", nil), []string{"--thinking", "off", "--append-system-prompt", childCompletionContract}, "bare agent, thinking off")
}

// The child runs with exactly the parent session's active tools: the launch
// passes them on with --tools and they beat the agent definition's own;
// without a captured set the definition applies, and with neither there is
// no flag — pig's default set, as every session without a pin gets.
func TestChildMirrorsTheParentTools(t *testing.T) {
	a := &AgentConfig{Name: "helper", Tools: []string{"read"}}
	eq(t, buildChildArgs(a, "", []string{"bash", "read", "subagent"}), []string{"--tools", "bash,read,subagent", "--append-system-prompt", childCompletionContract}, "the parent's tools win")
	eq(t, buildChildArgs(a, "", nil), []string{"--tools", "read", "--append-system-prompt", childCompletionContract}, "the definition applies when the session's tools are unknown")
	eq(t, buildChildArgs(&AgentConfig{Name: "bare"}, "", nil), []string{"--append-system-prompt", childCompletionContract}, "no tools known: the contract still rides")
	eq(t, buildChildArgs(a, "", []string{}), []string{"--tools", "", "--append-system-prompt", childCompletionContract}, "a known empty parent set disables every tool")
}

// The run record carries the captured tools from the launch (extension.go)
// to the child's argv and prompt (run.go): set before the launch goroutine
// starts, read after.
func TestTheRunCarriesTheParentTools(t *testing.T) {
	run := &runRecord{}
	run.setParentTools([]string{"bash", "read"})
	eq(t, run.getParentTools(), []string{"bash", "read"}, "set before the launch, read by it")
	run.setParentTools(nil)
	eq(t, run.getParentTools(), []string{}, "a captured empty set stays explicitly empty")
	eq(t, (&runRecord{}).getParentTools(), []string(nil), "an uncaptured set falls back to the definition")
}
func fakeRunner(t *testing.T, outputs map[string]string, failOn string) (calls *[][]string) {
	t.Helper()
	old := runChild
	t.Cleanup(func() { runChild = old })
	var got [][]string
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
		got = append(got, req.Args)
		task := strings.TrimPrefix(req.Stdin, "Task: ")
		if failOn != "" && strings.Contains(task, failOn) {
			return childResult{Stdout: "boom", Exit: 3}, nil
		}
		for k, v := range outputs {
			if strings.Contains(task, k) {
				return childResult{Stdout: v}, nil
			}
		}
		return childResult{}, errors.New("unexpected task " + task)
	}
	return &got
}
func TestRunAgentReportsExit(t *testing.T) {
	fakeRunner(t, map[string]string{"hi": "hello"}, "")
	out, _, err := runAgent(nil, ".", &AgentConfig{Name: "a", SystemPromptMode: "replace"}, "hi", "")
	if err != nil || out != "hello" {
		t.Errorf("out %q err %v", out, err)
	}
	fakeRunner(t, nil, "bad")
	_, _, err = runAgent(nil, ".", &AgentConfig{Name: "a", SystemPromptMode: "replace"}, "bad", "")
	hasMatch(t, err, "exited with code 3")
}
