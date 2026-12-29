# pig-kcode

One PiG Package, **two extensions**: the Go `kcode-agent` extension — the
combined build of four extensions that used to live in four separate
repositories — and the Rust `kcode-shell` extension for background jobs
(`pi.extensions: ["extensions/kcode-agent", "extensions/kcode-shell"]`).

### The `kcode-agent` extension (Go)

| Part (a Go package under `extensions/kcode-agent/`) | What it does | Origin |
|---|---|---|
| [`pwr/`](extensions/kcode-agent/pwr) | Keeps the computer awake while a Pig run is active (or the shell extension still has a task running), and releases the moment Pig goes idle | [xoviat/pig-pwr](https://github.com/xoviat/pig-pwr) 0.3.0 |
| [`whoami/`](extensions/kcode-agent/whoami) | Keeps only the active tier's `# Model policy` section in the appended system prompt and appends an `# Model identity` section for the running model | [xoviat/pig-whoami](https://github.com/xoviat/pig-whoami) |
| [`permissions/`](extensions/kcode-agent/permissions) | Owns the Package's permission model: the three sandbox modes read from `sandbox.json`, published to `kcode-shell` over the Package's link, and the escalation prompts, which originate here (see [permissions](#permissions)) | The Package's own; it replaced Pigpen's `pi-permission-system` port (0.1.1, a Go port of `@gotgenes/pi-permission-system` 39.0.3), whose rule engine is gone |
| [`subagents/`](extensions/kcode-agent/subagents) | Delegate to specialist agents defined in markdown: the `subagent` tool (list/get/status/stop/interrupt/resume/steer — every run a background run through a child `pig --mode rpc` process, in the fleet views) | [Pigpen `components/subagents`](https://github.com/MichaelKinsy/pigpen/tree/main/components/subagents) 0.5.0, a Go port of Nico Bailon's `pi-subagents` |

Each part keeps its own Go package, tests and identity; `extension.go` is the
single factory the Package loads — one `*sdk.Extension` carrying every handler,
tool, command and renderer, registered in the order the four extensions used
to load in. The SDK dispatches an event to every handler it holds, so the four
behave exactly as they did as separate extensions.

### The `kcode-shell` extension (Rust)

The second extension, `extensions/kcode-shell`, is the Rust background-job
extension — see [kcode-shell](#kcode-shell) below.

## Install

From npm, once published:

```bash
pig install npm:pig-kcode
```

From a checkout:

```bash
pig install ./pig-kcode            # records it in your settings
pig -e ./pig-kcode/extensions/kcode-agent    # or load the extension for one run
```

Then start a session (or `/reload`). The Go extension builds on first use, so
the host needs a Go toolchain (`pig setup go` installs one); later loads come
from the build cache. The Rust extension builds the same way and needs a Rust
toolchain (`cargo`).

## The extensions

### pig-pwr

Keep the computer awake while a Pig run is active — an agent turn, or a
background task kcode-shell is still running — so an automatic idle sleep
cannot interrupt work that is still going.

| Platform | Backend | System sleep | Display keep-alive |
|---|---|---|---|
| Windows | `SetThreadExecutionState` (kernel32) | yes | yes (`display = true`) |
| macOS | `caffeinate -i` (`-d` with `display`) | yes | yes (`display = true`) |
| Linux | `systemd-inhibit --what=sleep:idle` | yes | no (logind has no display inhibitor; a `display` request is dropped with one warning) |
| anything else | none | no-op | no-op |

Every backend fails soft: a missing tool or an unsupported OS logs one warning
at `session_start` and the extension stays a no-op. While a hold is up the
status line shows the `⚡` icon; it clears once everything has settled and the
30-second release grace has elapsed.

Settings, from the effective settings object under the top-level `pig-pwr` key:

```json
{
  "pig-pwr": {
    "enabled": true,
    "display": false
  }
}
```

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `true` | Master switch. `false` makes every handler a no-op. |
| `display` | `false` | Also keep the display on, where the backend supports it. |

Missing or wrongly typed values keep the defaults, so a bad setting cannot
break a session. The full behavior contract (hold reasons, the kcode-shell
status busy-watch, the release grace) is documented in the
[pig-pwr README](https://github.com/xoviat/pig-pwr#readme), whose history this
repository carries.

### pig-whoami

One `before_agent_start` handler that rewrites
`data["systemPromptOptions"]["appendSystemPrompt"]` in place:

- keeps only the `# Model policy: <tier>` section for the tier the running
  model belongs to and retitles it `# Model policy`, dropping the other tier's
  section;
- appends an `# Model identity` section naming the running model.

Tiers (`default`, `reasoning`) come from
`<config-root>/agent/extensions/pig-whoami/config.json`:

```json
{
  "rules": [
    { "model": "*mimo*pro*", "tier": "reasoning" },
    { "model": "*k3.1*", "tier": "reasoning" }
  ],
  "reasoningModel": "provider/mimo-pro"
}
```

The pattern is a case-insensitive glob (`*` matches any run of characters); the
first matching rule wins, and with no file the built-in rules above apply. A
file that exists but does not parse is an error, so a typo is visible instead
of being silently ignored.

`reasoningModel` is the concrete model the **reasoning tier** names: the
subagents part spawns it for a `model: reasoning` run (see below), while a
`default` run spawns pig's own default model and needs no configuration. With
no `reasoningModel`, a reasoning run fails with a message that says so.

### permissions

The Package's permission model — the three sandbox modes the shell
extension enforces around every spawn, owned by this part:

```json
{ "mode": "workspace-write" }
```

read from `<config-root>/agent/sandbox.json` (the file the shell reads its
runner settings from): `read-only`, `workspace-write` or
`danger-full-access`, defaulting to `workspace-write` — a missing file, a
missing field or an invalid value falls back fail-safe, exactly as the
shell's own config validation did.

- **The mode travels on the Package's link** (`link/`: one AF_UNIX server
  per session in this extension; kcode-shell is the persistent client, and
  the subagent children dial the same server). This extension publishes on
  `agent:permission` and answers `agent:permission.request`; the shell asks
  until an answer lands, so however the session_starts and the connect
  interleaved, exactly one answer arrives. The shell's `/permissions`
  command still overrides the mode per session, on top.
- **The prompts originate here.** When the model asks for a wider mode on
  a shell command — any time, on any call — the shell emits
  `agent:permission.ask` over the link (an id plus the byte-stable dialog
  title) and blocks on `agent:permission.answer`. This part shows the dialog — *Approve* or
  *Deny* with an optional reason — in the session that has the UI and
  answers with the verdict. **The prompt itself times out**: after
  `promptTimeoutSeconds` in `sandbox.json` (default 120s, capped at 240s so
  it always answers before the shell's own 300s ask deadline) it denies on
  its own with `timed out after <n>s with no answer`, and an answer that
  arrives later changes nothing. No UI, an escape, a dialog error, a missing
  answer or a missed deadline denies: fail-closed, nothing executes.

The old allow/ask/deny rule engine that lived here — Pigpen's
`pi-permission-system` port with its wildcards, `tool_call` gate, session
grants and `yoloMode` — is gone; the sandbox modes are the whole model now.

### pi-subagents

Delegate work to specialist agents defined in markdown files, in `.pi/agents/
<name>.md` (the project) or `~/.pi/agent/agents/<name>.md` (yours):

```markdown
---
name: helper
description: Helps with things
model: reasoning
tools: read, grep
---

You help.
```

The `subagent` tool is available from the start — there is no enable step —
and every run is a background run:

- `subagent {action: "list"}` lists the agents (`capabilities: true` adds each
  one's tools, model and thinking), `{action: "get", agent: "helper"}` shows
  one;
- `subagent {agent: "helper", task: "..."}` launches one agent in a child
  `pig --mode rpc` process: the call returns `Async: <agent> [<id>]` at once,
  the run lives in the fleet views, and its completion arrives as a
  `subagent-notify` notification that wakes the session. There is no
  foreground run and no `async` option: every launch detaches. Manage a run
  with `stop`, `interrupt`, `resume` and `steer`;
- **model** — a run spawns one of two tiers, named by the call's `model` or
  the agent's frontmatter `model` (the call wins): `reasoning` spawns the
  `reasoningModel` the pig-whoami config names, `default` (the default) spawns
  pig's own default model. No other model can be named;
- **thinking** — the parent's launch-time `thinking` parameter
  (`off`/`minimal`/`low`/`medium`/`high`/`xhigh`/`max`) overrides the agent's
  own for that run;
- **tools** — a child runs with exactly this session's active tools: the
  launch captures them and passes them with `--tools`, so a child can do
  whatever the parent agent can (the depth and concurrency limits still
  bound it). The agent's frontmatter `tools:` only applies when the
  session's own tool set cannot be read, and the output instruction's
  write/read-only wording follows the same effective set;
- **background tasks** — a completion notice is delivered only once the
  child has settled **and** its background tasks are all done: the parent
  queries the child over the Package's link (`bg-tasks` op, answered from
  the child's `kcode-shell:status` snapshot) and waits — polling once a second,
  bounded at 10 minutes — for the count to reach zero. The child's system
  prompt carries the matching contract (kill every background task before
  you complete), so the wait is normally over on the first query; a child
  the parent cannot reach any more counts as done, its tasks having died
  with it;
- run options: `timeoutMs`, `context` (`fresh` | `fork` — a branched copy of
  this session's transcript), `checkpointBeforeDeadlineMs` and
  `includeProgress`. The output file is the agent's own `output` /
  `outputMode` frontmatter — the call has no `output` option.

Thirteen agents ship with the package (the original's `scout`, `worker`,
`reviewer`, ...). `PIG_SUBAGENT_PIG_BINARY` names the pig to start for a
child; otherwise the pig running this extension, then a `pig` beside this
program, then `PATH`. A child may itself delegate only to depth 2
(`PI_SUBAGENT_MAX_DEPTH`), at most 4 children run at once, and a cancelled
call (Escape) stops its child. The Package's link (shared with kcode-shell:
one server per session, every peer on one persistent connection) stays
between a session, its children and its shell; the event bridge that used
to ride it is gone.

## kcode-shell

`extensions/kcode-shell` is the Rust extension from
[xoviat/pig-bg-tasks](https://github.com/xoviat/pig-bg-tasks): background bash
and PowerShell jobs for PiG with an optional
[mxc](https://github.com/microsoft/mxc) permission sandbox around every spawn.

- **Two composed shell tools** — `bash` everywhere (with `run_in_wsl` only
  where WSL is detected) and `powershell` on Windows — sharing one
  foreground/background execution path, sandbox permissions and
  Windows→WSL jobs.
- **Three permission modes**: `read-only`, `workspace-write`, and an explicit
  `danger-full-access` escape hatch. Confined jobs run in the mxc
  ProcessContainer (Windows), Bubblewrap (Linux) or Seatbelt (macOS). The
  mode comes from the agent extension over the Package's link
  (`agent:permission`, with `sandbox.json` as its default until the first
  answer), `/permissions` overrides it per session, and an escalation ask rides
  `agent:permission.ask` to the agent extension's prompt (see
  [permissions](#permissions)) — the shell keeps one persistent connection
  to this session's kcode-agent (its AF_UNIX transport is `uds_windows` on
  Windows) and an unanswered ask fails closed.
- **Background-job lifecycle**: timeout or manual backgrounding
  (`run_in_background`, `Ctrl+Shift+B`), completion notifications, hung-task
  reminders, output logs and whole-tree termination — plus a status channel
  pushed over the same link, which is exactly what the pig-pwr part of this
  Package listens to for its awake-hold.
- Event-driven supervision (exit, output, cancellation, status instead of
  polling loops) and oversized payloads spliced into temporary script files
  at the platform argument limits.

`core/` is the pig-sdk-free engine crate (policy, spawn, job registry, WSL
runner); `pig-sdk` is not on crates.io — pig resolves it to the staged
Rust SDK at cell-build time, and plain cargo (CI, local builds) resolves it
through the committed `.cargo/config.toml`, which patches crates-io to
`../../.pig/state/pigsdk/sdk-rs-d8f02d83c091a8c1`. The CI `rust` job stages
that SDK from `MichaelKinsy/PiG@v0.5.3` (the ref byte-identical to it), builds
and tests both crates on ubuntu and windows, and installs the Git for Windows
release candidate the Windows specs run against.

## pitui

`pitui/` is a snapshot of Pigpen's
[`components/pitui`](https://github.com/MichaelKinsy/pigpen/tree/main/components/pitui)
— the shared Go library (package `tui`) that `subagents` imports for its
fleet inspector and TUI panes. It is vendored at the repository root (no
history of its own) because it is not published as a module; the extension's
`go.mod` `replace` and `go.work` (in `extensions/kcode-agent/`) point at it.

## Development

```bash
npm test      # the extension's tests, every package (offline)
npm run vet   # go vet over the module, pitui included

# the Rust extension: both crates (plain cargo needs the staged pig-sdk
# that .cargo/config.toml points at — see shell above)
cargo build --manifest-path extensions/kcode-shell/core/Cargo.toml --all-targets
cargo test  --manifest-path extensions/kcode-shell/core/Cargo.toml --all-targets
cargo build --manifest-path extensions/kcode-shell/Cargo.toml --all-targets
cargo test  --manifest-path extensions/kcode-shell/Cargo.toml --all-targets

# cross-compile pig-pwr's backends from any host
for t in windows/amd64 darwin/arm64 linux/amd64 freebsd/amd64; do
  GOOS=${t%/*} GOARCH=${t#*/} go -C extensions/kcode-agent build ./pwr/internal/...
done

pig install ./extensions/kcode-agent ./extensions/kcode-shell --validate-only --json   # build + register both
pig package validate . --json                               # Package manifest check
```

The two Windows tests that need a real registry or process list probe the
capability first and skip with a `skip:` line when the host denies it (the
sandbox these tests may run under hides both), so a sandboxed run is green;
a healthy host — CI included — runs them for real.

Layout:

```text
package.json                      # npm Package: keyword pig-package, pi.extensions
cargo config                      # .cargo/config.toml: pig-sdk patch -> staged Rust SDK
.github/workflows/ci.yml          # go test matrix + rust job + package validate
extensions/kcode-agent/          # the Go extension (identity: kcode-agent)
  extension.go                    # the single factory: registers all four parts
  extension_test.go               # wiring smoke test
  go.mod go.sum go.work           # one module; replace/go.work point at ../../pitui
  pwr/                         # pig-pwr: keep the machine awake while a run is active
    extension.go                  #   Register(e): lifecycle handlers, combined hold
    taskwatch.go                  #   kcode-shell status subscription + reader
    internal/awake/               #   platform backends + keeper goroutine
    internal/diag/                #   diagnostics -> extension log, never stderr
    internal/bgtasks/             #   the kcode-shell status client (link events)
  whoami/                         # pig-whoami: policy tier + model identity
  permissions/                    # the permission model: modes, prompts (link events)
  link/                           # the Package's persistent link: one AF_UNIX
                                  #   server per session; the subagent children
                                  #   AND kcode-shell dial it, one connection each
  subagents/                      # pi-subagents: agents, rpc children
    builtin/                      #   the thirteen shipped agents (markdown)
    tooldefs.json                 #   the subagent tool's action schemas
extensions/kcode-shell/          # the Rust extension (identity: kcode-shell)
  Cargo.toml Cargo.lock           #   the pig-facing crate (tools, commands, events)
  src/ext/                        #   bash/powershell tools, task surface, permission bus
  core/                           #   the pig-sdk-free engine crate (own workspace)
  tests/                          #   smoke and WSL integration specs
pitui/                            # vendored shared tui library (snapshot)
```

## Provenance

The git history of this repository is the merged history of its sources:

- `pig-pwr` and `pig-whoami` in full (rewritten so `pig-whoami`'s files sit
  under `extensions/pig-whoami/`);
- Pigpen's history **restricted to the two extension directories** that were
  taken (`components/permissions/extensions/pi-permission-system`,
  `components/subagents/extensions/pi-subagents`), on the
  `subagents-rpc-children` line, so the `pig --mode rpc` child-run changes are
  included;
- `pig-bg-tasks` **restricted to what this Package ships**
  (`extensions/pig-bg-tasks/**`, now `extensions/kcode-shell/**`, and
  `.cargo/config.toml`), on its `master` line, so the Rust extension arrives
  with its own history;
- `pitui/` is a snapshot without history.

The consolidation into the single `extensions/kcode-agent` extension — the
moves, the one merged `go.mod`, each part's factory gaining a `Register`
that the shared `Extension()` calls, the renames to `extensions/kcode-agent`
and `extensions/kcode-shell` (and of `pwr` to `pwr`), and the event
bridge's removal — is ordinary commits on top; `git log` follows the
renames. The permissions part's rule engine was replaced by the Package's
own mode model in the same window.

The ports themselves credit their upstreams: `pi-permission-system` ports
[`@gotgenes/pi-permission-system`](https://github.com/gotgenes/pi-permission-system)
39.0.3 and `pi-subagents` ports Nico Bailon's `pi-subagents`, both made with
Pigpen's extension-porting skill (see the Pigpen components' `CREDITS.md`).

## Publish

```bash
npm test && pig package validate .
pig package publish . --to npm            # dry run: validates and shows npm's tarball
pig package publish . --to npm --yes      # npm publish, your .npmrc and scripts apply
```
