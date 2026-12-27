# pig-kcode

One PiG Package, **two extensions**: the Go `pig-kcode` extension — the
combined build of four extensions that used to live in four separate
repositories — and the Rust `pig-bg-tasks` extension for background jobs
(`pi.extensions: ["extensions/pig-kcode", "extensions/pig-bg-tasks"]`).

### The `pig-kcode` extension (Go)

| Part (a Go package under `extensions/pig-kcode/`) | What it does | Origin |
|---|---|---|
| [`pigpwr/`](extensions/pig-kcode/pigpwr) | Keeps the computer awake while a Pig run is active (or pig-bg-tasks still has a task running), and releases the moment Pig goes idle | [xoviat/pig-pwr](https://github.com/xoviat/pig-pwr) 0.3.0 |
| [`whoami/`](extensions/pig-kcode/whoami) | Keeps only the active tier's `# Model policy` section in the appended system prompt and appends an `# Model identity` section for the running model | [xoviat/pig-whoami](https://github.com/xoviat/pig-whoami) |
| [`permissions/`](extensions/pig-kcode/permissions) | Allow, ask and deny rules for tool calls: last-match-wins wildcard patterns, the `tool_call` gate for `bash`, the approval dialog, session grants and `yoloMode` | [Pigpen `components/permissions`](https://github.com/MichaelKinsy/pigpen/tree/main/components/permissions) 0.1.1, a Go port of `@gotgenes/pi-permission-system` 39.0.3 |
| [`subagents/`](extensions/pig-kcode/subagents) | Delegate to specialist agents defined in markdown: the `subagent` tool (list/get/status/stop/interrupt/resume/steer — every run a background run through a child `pig --mode rpc` process, in the fleet views) and the event bridge between parent and child sessions | [Pigpen `components/subagents`](https://github.com/MichaelKinsy/pigpen/tree/main/components/subagents) 0.5.0, a Go port of Nico Bailon's `pi-subagents` |

Each part keeps its own Go package, tests and identity; `extension.go` is the
single factory the Package loads — one `*sdk.Extension` carrying every handler,
tool, command and renderer, registered in the order the four extensions used
to load in. The SDK dispatches an event to every handler it holds, so the four
behave exactly as they did as separate extensions.

### The `pig-bg-tasks` extension (Rust)

The second extension, `extensions/pig-bg-tasks`, is the Rust background-job
extension — see [pig-bg-tasks](#pig-bg-tasks) below.

## Install

From npm, once published:

```bash
pig install npm:pig-kcode
```

From a checkout:

```bash
pig install ./pig-kcode            # records it in your settings
pig -e ./pig-kcode/extensions/pig-kcode   # or load the extension for one run
```

Then start a session (or `/reload`). The Go extension builds on first use, so
the host needs a Go toolchain (`pig setup go` installs one); later loads come
from the build cache. The Rust extension builds the same way and needs a Rust
toolchain (`cargo`).

## The extensions

### pig-pwr

Keep the computer awake while a Pig run is active — an agent turn, or a
background task pig-bg-tasks is still running — so an automatic idle sleep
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
break a session. The full behavior contract (hold reasons, the pig-bg-tasks
status-bus busy-watch, the release grace) is documented in the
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

### pi-permission-system

Allow, ask and deny rules for tool calls. A rule names a surface (a tool such
as `bash`, `read` or one of your own) and a wildcard pattern; the last matching
rule wins; a call that no rule names falls to the top-level `*` (default
`ask`). A denied call is refused with the reason the rule gives, and a tool
that is denied outright is not offered to the model.

Put the rules in `<agent dir>/extensions/pi-permission-system/config.json`, in
the original's format:

```json
{
  "yoloMode": false,
  "permission": {
    "*": "ask",
    "path": "allow",
    "external_directory": "allow",
    "bash": {
      "*": "ask",
      "git status": "allow",
      "npm *": { "action": "deny", "reason": "Use pnpm instead" }
    },
    "write": "deny"
  }
}
```

The ask is the approval dialog in PiG's select dialog: *Approve*, *Approve for
this session*, *Deny* and *Deny with a reason*. A dismissal, a missing UI or a
dialog failure denies, fail-closed; an approval for the session records a rule
that answers the next matching call and is cleared with the session;
`yoloMode` turns asks into allows. The `bash` gate matches simple commands and
each part of a `&&` / `||` / `;` / `|` / newline chain on its own, and floors
a wrapper (`sudo`, `env`, `xargs`, `nice`, `eval`, `sh -c`) to **ask** unless
its payload provably only reads.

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
- run options: `timeoutMs`, `context` (`fresh` | `fork` — a branched copy of
  this session's transcript), `checkpointBeforeDeadlineMs` and
  `includeProgress`. The output file is the agent's own `output` /
  `outputMode` frontmatter — the call has no `output` option.

Thirteen agents ship with the package (the original's `scout`, `worker`,
`reviewer`, ...). `PIG_SUBAGENT_PIG_BINARY` names the pig to start for a
child; otherwise the pig running this extension, then a `pig` beside this
program, then `PATH`. A child may itself delegate only to depth 2
(`PI_SUBAGENT_MAX_DEPTH`), at most 4 children run at once, and a cancelled
call (Escape) stops its child. Two event-bus channels
(`pi-subagents:event-to-parent:v1`, `pi-subagents:event-to-child:v1`) bridge
events between the parent link's session and its children.

## pig-bg-tasks

`extensions/pig-bg-tasks` is the Rust extension from
[xoviat/pig-bg-tasks](https://github.com/xoviat/pig-bg-tasks): background bash
and PowerShell jobs for PiG with an optional
[mxc](https://github.com/microsoft/mxc) permission sandbox around every spawn.

- **Two composed shell tools** — `bash` everywhere (with `run_in_wsl` only
  where WSL is detected) and `powershell` on Windows — sharing one
  foreground/background execution path, sandbox permissions and
  Windows→WSL jobs.
- **Three permission modes**: `read-only`, `workspace-write`, and an explicit
  `danger-full-access` escape hatch. Confined jobs run in the mxc
  ProcessContainer (Windows), Bubblewrap (Linux) or Seatbelt (macOS).
- **Background-job lifecycle**: timeout or manual backgrounding
  (`run_in_background`, `Ctrl+Shift+B`), completion notifications, hung-task
  reminders, output logs and whole-tree termination — plus a `pi.events`
  status channel, which is exactly what the pig-pwr part of this Package
  subscribes to for its awake-hold.
- Event-driven supervision (exit, output, cancellation, status instead of
  polling loops) and oversized payloads spliced into temporary script files
  at the platform argument limits.

`core/` is the pig-sdk-free engine crate (policy, spawn, job registry, link,
WSL runner); `pig-sdk` is not on crates.io — pig resolves it to the staged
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
`go.mod` `replace` and `go.work` (in `extensions/pig-kcode/`) point at it.

## Development

```bash
npm test      # the extension's tests, every package (offline)
npm run vet   # go vet over the module, pitui included

# the Rust extension: both crates (plain cargo needs the staged pig-sdk
# that .cargo/config.toml points at — see pig-bg-tasks above)
cargo build --manifest-path extensions/pig-bg-tasks/core/Cargo.toml --all-targets
cargo test  --manifest-path extensions/pig-bg-tasks/core/Cargo.toml --all-targets
cargo build --manifest-path extensions/pig-bg-tasks/Cargo.toml --all-targets
cargo test  --manifest-path extensions/pig-bg-tasks/Cargo.toml --all-targets

# cross-compile pig-pwr's backends from any host
for t in windows/amd64 darwin/arm64 linux/amd64 freebsd/amd64; do
  GOOS=${t%/*} GOARCH=${t#*/} go -C extensions/pig-kcode build ./pigpwr/internal/...
done

pig install ./extensions/pig-kcode --validate-only --json   # build + register check
pig package validate . --json                               # Package manifest check
```

Layout:

```text
package.json                      # npm Package: keyword pig-package, pi.extensions
cargo config                      # .cargo/config.toml: pig-sdk patch -> staged Rust SDK
.github/workflows/ci.yml          # go test matrix + rust job + package validate
extensions/pig-kcode/             # the Go extension (identity: pig-kcode)
  extension.go                    # the single factory: registers all four parts
  extension_test.go               # wiring smoke test
  go.mod go.sum go.work           # one module; replace/go.work point at ../../pitui
  pigpwr/                         # pig-pwr: keep the machine awake while a run is active
    extension.go                  #   Register(e): lifecycle handlers, combined hold
    taskwatch.go                  #   pig-bg-tasks status subscription + reader
    internal/awake/               #   platform backends + keeper goroutine
    internal/diag/                #   diagnostics -> extension log, never stderr
    internal/bgtasks/             #   the pig-bg-tasks status-bus client
  whoami/                         # pig-whoami: policy tier + model identity
  permissions/                    # pi-permission-system: allow/ask/deny gate
  subagents/                      # pi-subagents: agents, rpc children
    builtin/                      #   the thirteen shipped agents (markdown)
    tooldefs.json                 #   the subagent tool's action schemas
extensions/pig-bg-tasks/          # the Rust extension (identity: pig-bg-tasks)
  Cargo.toml Cargo.lock           #   the pig-facing crate (tools, commands, events)
  src/ext/                        #   bash/powershell tools, task surface, link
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
  (`extensions/pig-bg-tasks/**` and `.cargo/config.toml`), on its `master`
  line, so the Rust extension arrives with its own history;
- `pitui/` is a snapshot without history.

The consolidation into the single `extensions/pig-kcode` extension — the
moves, the one merged `go.mod`, and each part's factory gaining a `Register`
that the shared `Extension()` calls — is ordinary commits on top; `git log`
follows the renames.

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
