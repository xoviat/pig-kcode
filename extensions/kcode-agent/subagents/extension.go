// Package pi_subagents is a Go port (partial) of pi-subagents: delegation to child sessions. It ports the agent
// definitions, their discovery, the `subagent` tool's management and control actions, and the fleet views; see
// port/PORT.md.
package pi_subagents

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

const (
	extensionID   = "pi-subagents"
	subagentName  = "subagent"
	asyncWidget   = "subagent-async"
	promptSnippet = "For operator-requested delegation, use subagents; every run is a background run."
)

//go:embed tooldefs.json
var tooldefsJSON []byte

type toolDef struct {
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

func toolDefs() map[string]toolDef {
	var defs map[string]toolDef
	if err := json.Unmarshal(tooldefsJSON, &defs); err != nil {
		panic("pi-subagents: tooldefs.json: " + err.Error())
	}
	return defs
}

func init() {
	registerAction("list", []string{"agentScope", "capabilities"}, func(ctx sdk.Context, params map[string]any) (any, error) {
		return manageOutcome(listAgents(ctx.Cwd(), params))
	})
	registerAction("get", []string{"agent", "agentScope"}, func(ctx sdk.Context, params map[string]any) (any, error) {
		return manageOutcome(getAgent(ctx.Cwd(), params))
	})
}

// extensionHooks add what a slice registers (tools, commands, events, flags) to the extension. A slice appends its hook from
// an init() in its own file, so no slice edits New() for another.
var extensionHooks []func(e *sdk.Extension)

// manageOutcome is the tool result of a management action.
func manageOutcome(r manageResult) (any, error) {
	if r.isError {
		// Pi reports a refused action as a failed tool call: the content, empty details, the error flag on the event
		return nil, sdk.NewToolError(r.text)
	}
	return explicitOK{Content: r.text, Details: map[string]any{"mode": "management", "results": []any{}}}, nil
}

// New returns the subagents extension.
func New() *sdk.Extension {
	e := sdk.New(extensionID)
	Register(e)
	return e
}

// Register wires the subagents extension onto e: pig-kcode's factory registers
// all four extensions' handlers on one *sdk.Extension, and a standalone
// pi-subagents still registers itself under its own name.
func Register(e *sdk.Extension) {
	defs := toolDefs()

	e.RegisterTool(sdk.ToolDefinition{
		Name: subagentName, Label: "Subagent", Description: defs[subagentName].Description, Parameters: defs[subagentName].Parameters,
		PromptSnippet:    promptSnippet,
		PromptGuidelines: []string{"Do not invoke subagents unless the operator requested delegation directly or through applicable instructions."},
		Execute:          executeSubagent,
	})

	e.Command("subagents-fleet", "Show the subagent fleet inspector (Go port: the original's SubagentFleetComponent; its text view without a UI): /subagents-fleet", fleetCommand)

	// completion notices render in the transcript as one compact ● line (notify.go)
	e.MessageRenderer(subagentNotifyType, notifyRenderer)

	e.OnEvent(sdk.EventSessionStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		// The original asks git for the repository root while it starts (recovery of its worktrees); the port probes the
		// same way and has no worktrees to recover.
		_, _ = ctx.Exec("git", []string{"-C", ctx.Cwd(), "rev-parse", "--show-toplevel"})
		_ = ctx.SetWidget(asyncWidget, nil)
		// the async agents view: the registry's runs as the `subagent-async` widget rows, live while children run
		dir := ""
		if f, err := ctx.GetSessionFile(); err == nil && f != nil {
			dir, _ = ctx.SessionManager().GetSessionDir()
		}
		setChildSessionDir(dir)
		id := ""
		if sid, err := ctx.SessionManager().GetSessionID(); err == nil {
			id = sid
			setParentSessionID(id)
			link.Start(id) // this session's children and its shell talk over the Package's link (link/)
		}
		if parent := os.Getenv("PIG_PARENT_SESSION"); parent != "" {
			// this process is a delegated child: serve the parent link's operations on its own session. A steer is not
			// one of them — a running child is steered over its own RPC channel (rpc.go) — so the link is a generic
			// channel and any operation it does not know is refused by name.
			go link.ServeAsChild(parent, parentSessionIDFor(), func(op string, req map[string]any) (any, error) {
				switch op {
				case "bg-tasks":
					// this session's background tasks (kcode-shell's status snapshot): the parent waits them
					// out over the link before it delivers the completion notification (childtasks.go).
					return map[string]any{"running": backgroundTaskCount()}, nil
				default:
					return nil, fmt.Errorf("unknown link operation %q", op)
				}
			})
		}
		// kcode-shell's status snapshot for this session (childtasks.go): what a parent's `bg-tasks` query answers
		// from, in a child, and what seeds a parent's own view.
		bindBackgroundStatus()
		setCompletionSender(func(content string, display bool) error {
			// the original's pi.sendMessage for its completion notifications: triggerTurn wakes the model
			return ctx.SendMessage(subagentNotifyType, content, display, sdk.SendMessageOptions{TriggerTurn: sdk.Bool(true)})
		})
		fleet.reset()
		// The fleet this session had re-attaches from its sidecar (sidecar.go): the runs it showed before the process
		// exited, a run that had not finished paused — and from here every transition is written back to it.
		fleet.restore(dir, id)
		fleet.bindPersist(dir, id)
		fleet.setSink(func(rows []string) { _ = ctx.SetWidget(asyncWidget, rows) })
		return nil, nil
	})
	e.OnEvent(sdk.EventSessionShutdown, func(ctx sdk.Context, _ map[string]any) (any, error) {
		// the last snapshot of the session's fleet — a run still going is recorded paused — before stopAll cancels
		// its child; it also silences every later write, so those cancellations cannot rewrite it as `stopped`
		fleet.finalizePersist()
		fleet.stopAll()
		setChildSessionDir("")
		setParentSessionID("")
		link.Stop()
		setCompletionSender(nil)
		releaseBackgroundStatus() // the status snapshot dies with the session's bus
		closeInspectTempFiles()   // the inspect snapshots' blocking handles close, then the copies are removed
		fleet.setSink(nil)
		_ = ctx.SetWidget(asyncWidget, nil)
		return nil, nil
	})
	for _, hook := range extensionHooks {
		hook(e)
	}
}

// executeSubagent runs a management action (list, get) or one agent; every other input is refused (refuse.go).
func executeSubagent(ctx sdk.Context, params map[string]any) (any, error) {
	action := ""
	if v := params["action"]; v != nil {
		s, isString := v.(string)
		if !isString || jsTrim(s) == "" {
			return nil, sdk.NewToolError("action must be a non-empty management/control action, or omit action to run an agent.")
		}
		action = jsTrim(s)
	}
	if msg := refuseUnsupported(params, action); msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	if action == "" {
		return runOne(ctx, params)
	}
	return actions[action].run(ctx, params)
}

// explicitOK is a successful result that says so (the original's tool results carry isError: false).
type explicitOK struct {
	Content string
	Details any
}

func (r explicitOK) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Content string `json:"content"`
		Details any    `json:"details,omitempty"`
		IsError bool   `json:"is_error"`
	}{r.Content, r.Details, false})
}

// cancellation closes when the request is cancelled or the run is aborted (the user pressed Escape, the session ended):
// a child still running then is stopped.
func cancellation(ctx sdk.Context) (<-chan struct{}, func()) {
	var run <-chan struct{}
	if sig := ctx.Signal(); sig != nil {
		run = sig.Done()
	}
	return eitherDone(ctx.Done(), run)
}

// runOne is the single-agent run: {agent, task}, the original's one-child form.
func runOne(ctx sdk.Context, params map[string]any) (any, error) {
	if params["agent"] == nil && params["task"] == nil {
		return nil, sdk.NewToolError("Execution requires { agent, task? } for one child.")
	}
	name, _ := params["agent"].(string)
	name = jsTrim(name)
	if name == "" {
		return nil, sdk.NewToolError("Structured single-child execution requires agent to be a non-empty string.")
	}
	task, taskIsString := params["task"].(string)
	if params["task"] != nil && !taskIsString {
		return nil, sdk.NewToolError("Structured single-child task must be a string when provided.")
	}
	if task == "" {
		return nil, sdk.NewToolError(refusal("a run without `task`"))
	}
	// The launch deadline resolves before the agent does (the original's resolveSingleAgentLaunchTimeout runs in
	// execute, above the single-agent dispatch); `checkpointBeforeDeadlineMs` is validated with it, and `output` needs
	// the agent's own default, so it is resolved below with the run.
	timeoutMs, msg := runTimeoutParam(params)
	if msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	checkpointMs, msg := checkpointParam(params)
	if msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	if msg := nestedBlocked(os.Getenv); msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	scope := ResolveExecutionAgentScope(params["agentScope"])
	d := DiscoverAgents(ctx.Cwd(), scope)
	a, msg := ResolveAgentName(name, d.Agents)
	if a == nil {
		if diag := blockingDiagnostic(name, nil, d.Diagnostics); diag != nil {
			msg = fmt.Sprintf("Agent '%s' has invalid configuration: %s", name, diag.Error)
		} else if msg == "" {
			msg = fmt.Sprintf("Unknown agent '%s'. Available: %s.", name, strings.Join(sortedNames(d.Agents), ", "))
		}
		return nil, sdk.NewToolError(msg)
	}
	defaults, err := subagentSettingsFor(ctx.Cwd(), scope)
	if err != nil {
		return nil, sdk.NewToolError(err.Error())
	}
	withDefaults := defaults.apply(*a)
	a = &withDefaults
	requested, _ := params["cwd"].(string)
	cwd, err := resolveRunCwd(ctx.Cwd(), requested)
	if err != nil {
		return nil, sdk.NewToolError(err.Error())
	}
	if w := noExtensionsWarning(a); w != "" {
		ctx.Notify(w, "warning")
	}
	// The child's model is one of two tiers (model.go): the call's `model`
	// wins, else the agent's frontmatter, else the default tier. A default
	// child spawns with pig's own default model; a reasoning child with the
	// reasoning model the pig-whoami config names.
	tier, err := resolveModelTier(params["model"], a.Model)
	if err != nil {
		return nil, sdk.NewToolError(err.Error())
	}
	model, err := concreteModel(ctx, tier)
	if err != nil {
		return nil, sdk.NewToolError(err.Error())
	}
	// The parent's `thinking` overrides the agent's own for this run.
	if v := params["thinking"]; v != nil {
		t, ok := v.(string)
		if !ok || !thinkingLevels[strings.TrimSpace(t)] {
			return nil, sdk.NewToolError("thinking must be one of off, minimal, low, medium, high, xhigh, max.")
		}
		overridden := *a
		overridden.Thinking = strings.TrimSpace(t)
		a = &overridden
	}
	includeProgress, msg := includeProgressParam(params)
	if msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	contextMode, msg := contextParam(params)
	if msg != "" {
		return nil, sdk.NewToolError(msg)
	}
	// The output file and its mode come from the agent's own frontmatter: the call has no `output`/`outputMode`
	// options any more (runopts.go binds what the definition declares).
	outputFile := a.Output
	outputMode := a.OutputMode
	var forkID string
	if contextMode == "fork" || (params["context"] == nil && a.DefaultContext == "fork") {
		// explicit fork is strict with the original's errors; the agent's implicit `defaultContext: fork` prefers a
		// branch and falls back to fresh when the parent session cannot make one (the original's canUseImplicitFork)
		id, ferr := forkParentSession(ctx, childSessionDirFor())
		switch {
		case ferr == nil:
			forkID = id
		case params["context"] != nil:
			return nil, sdk.NewToolError(ferr.Error())
		}
	}
	run := fleet.beginRun("single", a.Name, task, cwd)
	run.setOutputMode(outputMode)
	// The child runs with exactly this session's active tools (buildChildArgs
	// passes them on). A session whose tool set cannot be read leaves the run
	// without one, so the agent definition's own tools apply.
	if tools, err := ctx.GetActiveTools(); err == nil {
		run.setParentTools(tools)
	}
	if forkID != "" {
		run.setForkID(forkID)
	}
	outputPath := singleOutputPath(outputFile, run.id, childSessionDirFor())
	run.setLaunchOptions(timeoutMs, checkpointMs, outputPath) // the child's prompt gets the output instruction (run.go)
	// Every run is a background run: the child detaches, the call returns the
	// async receipt, and the completion arrives as a notification that wakes
	// this session (async.go). A foreground run is not supported.
	startAsyncRunOn(run, cwd, a, task, model, paneHostFor(ctx, defaults))
	details := map[string]any{"mode": "single", "results": []any{}, "asyncId": run.id}
	if includeProgress {
		details["progress"] = []any{detachedProgressRecord(a, task, model)}
	}
	return explicitOK{Content: asyncStartedMessage(a.Name, run.id), Details: details}, nil
}

// includeProgressParam reads `includeProgress`: set, the result carries the run's full progress record (the original's
// AgentProgress; its subagent-executor.ts adds details.progress only when the flag is set, default false).
func includeProgressParam(params map[string]any) (bool, string) {
	v, ok := params["includeProgress"]
	if !ok || v == nil {
		return false, ""
	}
	if b, isBool := v.(bool); isBool {
		return b, ""
	}
	return false, "includeProgress must be a boolean when provided."
}

// paneHostFor is the pane runner for this session, or nil when children run hidden (the settings, the terminal's
// environment, the platform). An in-memory parent session has no directory, so the runner uses a temporary one.
func paneHostFor(ctx sdk.Context, s subagentSettings) paneRunner {
	if !panesEnabled(s, os.Getenv, runtime.GOOS) {
		return nil
	}
	dir := ""
	if f, err := ctx.GetSessionFile(); err == nil && f != nil {
		dir, _ = ctx.SessionManager().GetSessionDir()
	}
	return &paneHost{socket: os.Getenv("HC_TERMINAL_SOCKET"), parent: os.Getenv("HC_TERMINAL_ID"), sessionDir: dir, notify: ctx.Notify}
}
