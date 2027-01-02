package pi_subagents

import (
	"fmt"
	"sort"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// The port does not run everything the original runs. Whatever it does not run is refused with this one message, which
// names the original (pinned in provenance.json) as the working alternative: never a silent fallback, never a partial run.
const (
	portPackageName  = "pig-kcode"
	originalSpec     = "npm:pi-subagents@0.73.1"
	refusalFormatFmt = "%s (Go port) does not support %s yet. Install the original extension, %s, which runs unchanged in PiG."
)

// refusal is the text of a refused feature.
func refusal(feature string) string {
	return fmt.Sprintf(refusalFormatFmt, portPackageName, feature, originalSpec)
}

// A management or control action the port runs, with the parameters it reads. Every slice that ports an action registers it
// from its own file, so the refusal below shrinks as the port grows and no slice edits another's lists.
type action struct {
	params  map[string]bool
	run     func(ctx sdk.Context, params map[string]any) (any, error) // default runtime adapter (tests)
	runWith func(rt *subagentRuntime, ctx sdk.Context, params map[string]any) (any, error)
}

var (
	// runParams are the parameters an execution ({agent, task}) honors.
	runParams = map[string]bool{"agent": true, "task": true, "agentScope": true, "cwd": true, "model": true, "thinking": true, "includeProgress": true}
	actions   = map[string]*action{}
)

// portedEverywhere are the options the port runs on every path where one can appear, so an action that does not read
// one ignores it as the original's actions ignore an extra key — none may ever fall through to the install refusal.
// `context` is a launch option; every run is a background run, and `output`/`outputMode` come from the agent's
// frontmatter, so none of those three is a call option any more.
var portedEverywhere = map[string]bool{"context": true}

// registerRunParams marks execution parameters as ported.
func registerRunParams(names ...string) {
	for _, n := range names {
		runParams[n] = true
	}
}

// registerAction marks a management or control action as ported; params are the parameters besides `action` it reads.
func registerAction(name string, params []string, run func(ctx sdk.Context, params map[string]any) (any, error)) {
	registerRuntimeAction(name, params, func(_ *subagentRuntime, ctx sdk.Context, params map[string]any) (any, error) {
		return run(ctx, params)
	})
}

// registerRuntimeAction registers an action that uses its extension instance's runtime state.
func registerRuntimeAction(name string, params []string, run func(rt *subagentRuntime, ctx sdk.Context, params map[string]any) (any, error)) {
	a := &action{params: map[string]bool{"action": true}, runWith: run}
	a.run = func(ctx sdk.Context, params map[string]any) (any, error) {
		return run(defaultRuntime, ctx, params)
	}
	for _, p := range params {
		a.params[p] = true
	}
	actions[name] = a
}

func (a *action) runRuntime(rt *subagentRuntime, ctx sdk.Context, params map[string]any) (any, error) {
	if a.runWith != nil {
		return a.runWith(rt, ctx, params)
	}
	return a.run(ctx, params)
}

// Inputs that start a workflow (the original's only orchestration: parallel and chained runs are workflow scripts).
// `workflowScript` is not among them: the option is gone from the schema entirely, so a call that sets it is refused
// with the generic unported-option refusal below.
var workflowParams = []string{"workflow", "workflowScriptPath"}

// Legacy top-level orchestration inputs (the original itself refuses them in favor of workflowScript; the port has no workflow runtime).
var legacyOrchestrationParams = []string{"tasks", "chain", "parallel", "concurrency", "chainDir", "chainName"}

// present lists the parameters the model set (a JSON null counts as unset), sorted.
func present(params map[string]any) []string {
	var keys []string
	for k, v := range params {
		if v != nil {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func has(params map[string]any, name string) bool { return params[name] != nil }

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = "`" + n + "`"
	}
	return strings.Join(q, ", ")
}

func optionsFeature(names []string) string {
	if len(names) == 1 {
		return "the " + quoteList(names) + " option"
	}
	return "the " + quoteList(names) + " options"
}

// refuseUnsupported returns the refusal for the first unported input of a call to the subagent tool, or "" when the
// port runs every parameter that is set. name is the call's action ("" for an execution).
func refuseUnsupported(params map[string]any, name string) string {
	var set []string
	for _, n := range workflowParams {
		if has(params, n) {
			set = append(set, n)
		}
	}
	if len(set) > 0 {
		return refusal("workflow runs (" + quoteList(set) + ")")
	}
	for _, n := range legacyOrchestrationParams {
		if has(params, n) {
			set = append(set, n)
		}
	}
	if len(set) > 0 {
		return refusal("parallel and chain runs (" + quoteList(set) + ")")
	}
	allowed := runParams
	if name != "" {
		a := actions[name]
		if a == nil {
			return refusal("the `" + name + "` action")
		}
		allowed = a.params
	}
	for _, k := range present(params) {
		if !allowed[k] && !portedEverywhere[k] {
			set = append(set, k)
		}
	}
	if len(set) > 0 {
		return refusal(optionsFeature(set))
	}
	return ""
}
