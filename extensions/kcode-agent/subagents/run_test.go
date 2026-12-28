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
	eq(t, buildChildArgs(a, ""), []string{"--thinking", "high", "--tools", "read,grep", "--append-system-prompt", "You help."}, "append mode, default tier")
	a.SystemPromptMode = "replace"
	eq(t, buildChildArgs(a, "p/reasoning"), []string{"--model", "p/reasoning", "--thinking", "high", "--tools", "read,grep", "--system-prompt", "You help."}, "replace mode, the configured reasoning model")
	eq(t, buildChildArgs(&AgentConfig{Name: "bare", SystemPromptMode: "replace", Thinking: false}, ""), []string{"--thinking", "off"}, "bare agent, thinking off")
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
	out, _, err := runAgent(nil, ".", &AgentConfig{Name: "a", SystemPromptMode: "replace"}, "hi", "", nil)
	if err != nil || out != "hello" {
		t.Errorf("out %q err %v", out, err)
	}
	fakeRunner(t, nil, "bad")
	_, _, err = runAgent(nil, ".", &AgentConfig{Name: "a", SystemPromptMode: "replace"}, "bad", "", nil)
	hasMatch(t, err, "exited with code 3")
}
