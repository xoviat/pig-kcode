# pig-kcode

`pig-kcode` is one PiG package containing two extensions:

- **`kcode-agent` (Go)** combines keep-awake holds, model identity/policy,
  sandbox permission prompts, and SDK child-session subagents in one extension factory.
- **`kcode-shell` (Rust)** provides sandboxed Bash and PowerShell execution,
  foreground/background job control, output logs, and completion notices.

The extensions share a persistent, per-session local link. The agent owns
permission policy and UI prompts; the shell owns process execution and job
state. Subagent children run the same two extensions, with their prompts
forwarded through the agent hierarchy to the root session's UI.

## Install

From npm:

```bash
pig install npm:pig-kcode
```

From a checkout:

```bash
pig install ./pig-kcode
# Or load only the agent extension for one run:
pig -e ./pig-kcode/extensions/kcode-agent
```

The package manifest loads both extensions:

```json
{
  "pi": {
    "extensions": [
      "extensions/kcode-agent",
      "extensions/kcode-shell"
    ]
  }
}
```

The first load builds the extensions. The Go extension needs a Go toolchain
(`pig setup go` can install one); the Rust extension needs Cargo. Start a new
session or run `/reload` after installation.

## Architecture

```text
root PiG session
├─ kcode-agent
│  ├─ pwr: session activity leases → keep-awake coordinator
│  ├─ whoami: active model tier + model identity
│  ├─ permissions: mode publication + root UI prompts
│  └─ subagents: run registry, child-session control, completion handoffs
├─ kcode-shell
│  ├─ bash / powershell tools
│  ├─ mxc sandbox and escalation requests
│  └─ foreground/background job registry and output events
└─ per-session AF_UNIX link
   ├─ permission mode and verdict events
   ├─ shell status snapshots and transitions
   └─ child operations, including completion waits

subagent child session (PiG extension SDK createAgentSession)
├─ its own agent, shell, session, and link
├─ provenance persisted in the session log before extensions bind
├─ a persistent child operation link to its parent agent
└─ parent-bound permission requests, forwarded recursively to the root UI
```

The link uses one JSON object per line over an AF_UNIX socket (including on
Windows). Socket names are salted hashes of session IDs and live in a per-user
directory. The agent listens; the shell and subagent children connect.

The transport is event-driven:

- shell busy changes and connection establishment publish fresh status;
- initial discovery uses one snapshot request, not request retry loops;
- a single shell link supervisor owns dialing: the first attempt 750ms after
  start, then 15s retries while disconnected, and a 15s retry after a later
  disconnect;
- shell disconnect releases the power hold without liveness probes;
- a child's completion gate is one operation released by a status event;
- child session events settle runs and deliver their final assistant message.

Timeouts still bound prompts, child-session control, link operations, and completion
waits. Timer-driven UI repainting only updates elapsed/activity text; it does
not poll process or job state.

## Shared-cell state (PiG gh-839)

PiG gh-839 may run several logical child sessions' extension instances in one
cell process, so state that belongs to a session or run is instance-local:

- **kcode-agent**: the subagent fleet, completion notifier, completion
  handoffs, worker leases, background gate, session identity/directory, child
  concurrency slots and provenance are owned by one `subagentRuntime` per
  extension instance. pwr owns one activity-lease coordinator per session
  generation plus its engine, task watcher and link reference on the extension
  instance; replacement/shutdown closes the old coordinator and invalidates all
  old leases and handoffs before publishing the new generation. Permission
  override/inherited policy, waiters and link handlers live on one
  `permissionSession`. The Go link exposes reference-counted per-session
  `Session` endpoints; permissions, subagents and pwr acquire their own
  reference for the same logical session (so one part's shutdown does not
  close the other's server), and different sessions listen and dispatch
  independently. On `session_shutdown` the runtime registry entry is removed,
  the session context is cancelled and host context references are cleared;
  `session_start` re-arms a fresh generation. Fleet
  inspector state is runtime-owned too: each logical session has its own
  inspector-open flag, resolves run ids against its own fleet, and owns the
  temp inspect snapshots that its plugins create; shutting one session down
  closes and removes only that runtime's snapshots.
- **kcode-shell**: each extension instance builds its own job `Registry`, link
  `Link`, permission `Permission`, status `Events` and policy `Engine`; task IDs,
  job state, shell status/permission state, event delivery, background-hint
  refcount and shutdown never cross instances. Each instance's `Engine` carries
  its own immutable `RunnerConfig` (`shellPath`, `userlandDir`, agent helper
  PATH) resolved at `session_start`, passed through request construction and
  runner selection; replacing the session re-arms the engine with the new
  config and clears the instance's jobs/notifier. Shell executable resolution is
  cached per configured input, and runner availability is derived for that
  input rather than pinned process-wide.

Remaining process-global state in the Rust shell crate (documented rather than
claimed isolated): the input-keyed shell executable resolution cache, PowerShell
executable cache, the global sandbox config home/cache, and diagnostic trace
logging. These are host/config mechanical choices; per-session runner
configuration, policy, jobs, status, hint and link traffic are isolated.

## Permissions and sandboxing

Configure the default mode in `<config-home>/agent/sandbox.json`:

```json
{
  "mode": "workspace-write",
  "promptTimeoutSeconds": 120
}
```

| Mode | Meaning |
|---|---|
| `read-only` | Confine execution to reads. |
| `workspace-write` | Also allow the workspace and the sandbox's documented temporary/toolchain locations. |
| `danger-full-access` | Disable confinement for the call/session that explicitly uses this mode. |

A missing file, invalid JSON, missing mode, or unknown mode falls back to
`workspace-write`. The **agent extension** owns the effective policy: a root
session's `/permissions <mode>` override is installed in the root agent (and
is published to its shell); a delegated child agent mirrors the parent
agent's policy over the parent link at startup and follows later changes
over a persistent event subscription, recursively through nested children.
The shell keeps no override of its own — it enforces the policy the agent
published, falling back to `sandbox.json` only until the first link answer.
A child cannot change its mode with `/permissions`; the child agent refuses
it because the parent policy is authoritative.

The shell enforces the effective mode with mxc: ProcessContainer on Windows,
Bubblewrap on Linux, and Seatbelt on macOS. A sandbox denial can be retried
once with a narrower sufficient escalation and a justification. Escalation is
never inferred from a denied command's text alone.

### Prompt routing

Every escalation request follows this path:

```text
requesting shell
  → requesting session's kcode-agent
  → parent kcode-agent, when PIG_PARENT_SESSION is set
  → … recursively …
  → root kcode-agent's Approve / Deny dialog
  → verdict returned along the same chain
```

A requesting agent whose authoritative policy already grants the requested
mode approves silently, without showing a dialog: if the parent is already
`danger-full-access`, a child's stale escalation to `danger-full-access` is
automatically allowed. Thus delegated child sessions do **not** deny merely
because they have no UI, and pane/UI behavior is not involved. The root
dialog can include a denial reason. Prompt work runs off link reader
goroutines, and actual UI dialogs are serialized so they cannot overlap.

The prompt timeout defaults to 120 seconds and is capped at 240 seconds, below
the shell's 300-second ask deadline. A late answer cannot reverse a timeout.
No UI, escape, dialog error, unreachable parent, malformed verdict, or missed
deadline denies the escalation; the escalated command is not executed.

## Subagents

Agents are Markdown files in either:

- `.pi/agents/<name>.md` — project agents;
- `~/.pi/agent/agents/<name>.md` — user agents.

Project definitions win name collisions in the default `both` scope.

```markdown
---
name: helper
description: Helps with focused implementation tasks
model: reasoning
thinking: high
tools: read, grep, bash
---

You help with focused implementation tasks.
```

Thirteen built-in agent definitions are included. Discover them before use:

```text
subagent({ action: "list", capabilities: true })
subagent({ action: "get", agent: "helper" })
```

### Launch and completion

```text
subagent({
  agent: "helper",
  task: "Implement the focused change and run its tests"
})
```

Every launch is asynchronous. The tool returns an `asyncId` immediately; the
child runs as an SDK child session owned by an `AgentSessionRuntime` (through
the Go extension SDK's `ctx.CreateAgentSession`), and completion arrives as a
`subagent-notify` message that triggers the parent session. The parent keeps
its activity worker lease until that completion turn starts (`agent_start`,
or immediately when the parent turn is already active after a successful
send); the notice send only queues the handoff, it never releases the lease.
Return control instead of sleeping or polling for the result. Active steering
and follow-up turns reuse the same child session; `resume` opens the child's
persisted session file. Provenance (run id, parent session id, role, depth) is
written to the session log as non-model metadata before the child's extensions
bind; no per-child environment mutation is used.

Each child receives the parent's **exact active tool set**, including an
explicitly empty set. The agent definition's `tools:` list is a fallback only
when the parent's active set cannot be read. Unknown tool availability leaves
Pig's default tool selection; a known empty set is passed as an explicit empty
structured `tools` allowlist and grants none.

The task is sent as the child session prompt rather than as a shell argument.
The child receives the agent's system prompt plus a contract requiring it to
stop its background jobs before finishing. A child may delegate up to depth 2
(`PI_SUBAGENT_MAX_DEPTH`), and one parent runs at most four child sessions
concurrently.

### Parent control surface

| Action | Behavior |
|---|---|
| `status` | Show the fleet or one run; `view: "transcript"` reads a child's transcript. |
| `stop` | Cancel the run and terminate its child. A stopped run cannot be resumed. |
| `interrupt` | Cancel the current turn as paused, preserving a resumable session. |
| `steer` | Send guidance into the running child session turn; if delivery is unavailable, queue a follow-up turn on the same session. |
| `steer` with `mode: "follow_up"` | Always queue the next turn without interrupting the current one. |
| `resume` | Start a new run ID on a paused, failed, or completed run's persisted child session. |

Examples:

```text
subagent({ action: "status", id: "run-1" })
subagent({ action: "steer", id: "run-1", message: "Narrow the fix to parser.go" })
subagent({ action: "interrupt", id: "run-1" })
subagent({ action: "resume", id: "run-1", message: "Continue with tests" })
subagent({ action: "stop", id: "run-1" })
```

Steering acknowledgements are bounded, and shell link connects/writes have
three-second timeouts, so control commands cannot wedge behind an unresponsive
peer. Session shutdown stops all live children and disposes their SDK sessions
concurrently under a bounded deadline. Resumed runs reuse the persisted
model, output path, output mode, working directory, and structured launch
spec; `resume` therefore rejects a model override. A stopped run, live run,
legacy v1 sidecar run, or run without a pinned session cannot be resumed.

### Run options

- `model`: `default` selects the host's configured default provider/model
  (even when `context: "fork"`); `reasoning` uses the configured
  `reasoningModel`. Arbitrary provider/model names are rejected.
- `thinking`: `off`, `minimal`, `low`, `medium`, `high`, `xhigh`, or `max`.
- `timeoutMs` / `maxRuntimeMs`: wall-clock deadline; launches and resumes
  default to 30 minutes, so no child run is unbounded.
- `checkpointBeforeDeadlineMs`: busy-run handoff lead before the hard deadline,
  defaulting to `180000` (3 minutes) when omitted; an explicit positive value
  is preserved (the short-timeout guard still skips a checkpoint that would
  fall less than a second after launch). At the checkpoint the runtime asks the
  child's shell to terminate all of that logical child's jobs over the link,
  then steers the child to stop work, make **no further tool calls**, and reply
  with a concise handoff covering changed files, build/test state, remaining
  work, and commit/PR state. A returned handoff is kept as the run's answer and
  completion notification; an unresponsive child still times out at the hard
  deadline.
- `context`: `fresh` or `fork`; fork continues a branched parent transcript.
- `includeProgress`: include the detached progress record in the receipt.
- `cwd`: child working directory, resolved and validated before launch.

Durable output is configured on the agent with `output` and `outputMode`
(`inline` or `file-only`), not as a per-call option. Run metadata is persisted
in a session sidecar so fleet status and resume survive host restarts without
persisting the child's environment.

This implementation intentionally supports single-child execution and the
control actions above. It does **not** support `workflowScript`, foreground
subagent calls, scripted fan-out, or Herdr pane integration.

### Background-job completion gate

If the child's effective tools include `bash` or `powershell`, child-session
settlement does not immediately produce the parent's completion notice. The
parent sends one `bg-tasks-wait` operation. The child waits on shell status
events until its running count reaches zero, then replies; the parent then
disposes the child session and publishes the result.

At a deadline checkpoint the child runtime stops its shell's running jobs
directly over the link (a bounded child operation paired with a shell event and
acknowledgement), records the empty task set, and steers the child to hand off
without making more tool calls; the model does not spend the remaining lead
time listing and stopping tasks with tools.

An unknown status is not treated as zero. Cancellation closes the operation
connection, and both sides have deadlines (the completion wait is capped at
ten minutes). A shell-free child skips this gate. An unreachable child is
considered gone; child-session disposal then terminates its remaining jobs.

## `kcode-shell`

The shell extension provides composed `bash` and `powershell` tools with one
execution/sandbox/job lifecycle:

- foreground execution with timeout and cancellation;
- explicit background launch and Ctrl+Shift+B promotion;
- event-driven exit/output notification and bounded log reads;
- hung-job reminders and whole-process-tree termination;
- output caps and oversized command payloads written to bounded script files;
- optional Windows→WSL execution where WSL is available.

Background logs are stored by the extension. Use `bg_list`, `bg_output`, and
`bg_stop` for inspection and control; completion notifications arrive without
output polling. Session shutdown kills remaining jobs and drains final status
emissions with a bounded wait.

`core/` is the SDK-independent Rust engine. `src/ext/` adapts it to PiG tools,
commands, events, and the agent link.

## Keep awake (`pwr`)

The agent extension holds the machine awake while an agent run, shell job, or
detached async subagent worker is active. All three acquire the same generic
activity lease through one coordinator owned by the current session
generation; leases are independent, so closing one never releases another.
The coordinator alone computes the combined hold, the display flag (the OR of
live leases' flags), the status line and the release window from the live
leases.

The parent session — not the child session — owns the async worker lease from
before the child launches until the completion notice has been handed to a
parent agent turn. The completion handoff registers its pending notice before
the host send (`sendMessage` may start the parent reentrantly), retains every
lease in a grouped completion batch, and closes a worker lease on the next
parent `agent_start`, or immediately after a successful send when the parent
turn is already active. Child disposal is bounded and decoupled so a wedged
child `session_shutdown` cannot delay notice delivery. The 30-second release
grace remains for ordinary last-lease release and cancels when a lease returns
inside the window; the same 30-second bound is the fallback for a sent notice
whose parent-start signal was lost. Session replacement and root
`session_shutdown` close the old generation immediately — invalidating every
old lease and releasing the old engine hold before a new coordinator is
published — so a stale close cannot release or retain a new session's hold.
Session shutdown releases immediately with no grace.

| Platform | Backend | System sleep | Optional display hold |
|---|---|---|---|
| Windows | `SetThreadExecutionState` | Yes | Yes |
| macOS | `caffeinate -i` (`-d` for display) | Yes | Yes |
| Linux | `systemd-inhibit --what=sleep:idle` | Yes | No; one warning if requested |
| Other | None | No-op | No-op |

Backends fail soft. While held, the status line shows `⚡`.

Settings under `pig-pwr`:

```json
{
  "pig-pwr": {
    "enabled": true,
    "display": false
  }
}
```

Missing or wrongly typed values use the defaults. Shell status and disconnect
events drive the task lease; the parent subagent runtime drives the worker
lease through the same activity controller; there are no steady-state liveness
requests.

## Model policy and identity (`whoami`)

Before each agent start, `whoami` keeps only the active model tier's
`# Model policy` section and appends a `# Model identity` section naming the
running model. This recomputes from the current session's resolved model (never
a forked parent's saved model), and replaces any stale identity section. A
`default`-tier subagent explicitly selects the host's configured default
provider/model, even when forked from a session with another saved model; the
`reasoning` tier selects `reasoningModel` from the config below, and `resume`
reuses the persisted child model.

Configure tiers in
`<config-home>/agent/extensions/pig-whoami/config.json`:

```json
{
  "rules": [
    { "model": "*mimo*pro*", "tier": "reasoning" },
    { "model": "*k3.1*", "tier": "reasoning" }
  ],
  "reasoningModel": "provider/mimo-pro"
}
```

Patterns are case-insensitive globs; the first match wins. With no file, the
built-in rules above apply. A file that exists but cannot be parsed is an
error. `reasoningModel` is required only when a subagent requests the
`reasoning` tier; `default` needs no additional configuration.

## Development

```bash
# Go extension
go -C extensions/kcode-agent test ./... -timeout 5m
go -C extensions/kcode-agent test -race ./... -timeout 5m
go -C extensions/kcode-agent vet ./...
go -C pitui vet ./...

# Rust extension and SDK-independent core
cargo test --manifest-path extensions/kcode-shell/Cargo.toml --all-targets
cargo test --manifest-path extensions/kcode-shell/core/Cargo.toml --all-targets
cargo clippy --manifest-path extensions/kcode-shell/Cargo.toml --all-targets -- -D warnings
cargo clippy --manifest-path extensions/kcode-shell/core/Cargo.toml --all-targets -- -D warnings

# Package validation
pig install ./extensions/kcode-agent ./extensions/kcode-shell --validate-only --json
pig package validate . --json
```

Cross-compile the power backends where needed:

```bash
for t in windows/amd64 darwin/arm64 linux/amd64 freebsd/amd64; do
  GOOS=${t%/*} GOARCH=${t#*/} go -C extensions/kcode-agent build ./pwr/internal/...
done
```

Plain Cargo resolves `pig-sdk` through `.cargo/config.toml` to the staged SDK
path. CI stages that SDK from `MichaelKinsy/PiG@v0.5.3`, then builds/tests both
crates on Linux and Windows. Windows tests that require real registry/process
capabilities probe first and skip only when the host denies those capabilities.

### Layout

```text
package.json                       package manifest and extension list
.cargo/config.toml                 local staged Rust SDK patch
.github/workflows/ci.yml            Go, Rust, and package CI
extensions/kcode-agent/
  extension.go                     single combined extension factory
  pwr/                              keep-awake lifecycle
  whoami/                           model policy and identity
  permissions/                      mode, prompt routing, root dialog
  link/                             persistent local transport
  subagents/                        agents, SDK child runner, control, fleet, sidecar
extensions/kcode-shell/
  src/ext/                          PiG tools, commands, link, permissions
  core/                             sandbox/process/job engine
pitui/                              vendored shared Go TUI library
```

## Provenance

The repository combines code and history from:

- [`xoviat/pig-pwr`](https://github.com/xoviat/pig-pwr);
- [`xoviat/pig-whoami`](https://github.com/xoviat/pig-whoami);
- Pigpen's subagent components, originally ported from Nico Bailon's
  `pi-subagents`;
- [`xoviat/pig-bg-tasks`](https://github.com/xoviat/pig-bg-tasks), now
  `kcode-shell`;
- Pigpen's `pitui`, vendored because it is not published as a Go module.

The old permission rule engine, event bus, scripted subagent workflows, and
Herdr pane runtime are not part of the current implementation.

## Publish

```bash
npm test && pig package validate .
pig package publish . --to npm            # dry run
pig package publish . --to npm --yes      # publish
```
