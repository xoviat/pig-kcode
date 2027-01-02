# Changelog

All notable changes to the **pig-kcode** Package. The component extensions
keep their own release histories in git (see README, *Provenance*).

## [0.6.2] - 2027-01-02

- **Detached async subagents keep the parent session awake until completion
  is handed off.** Each parent session now owns a session-generation
  activity-lease coordinator shared by agent runs, shell tasks, and detached
  subagent workers, replacing the per-activity keep-awake reasons and worker
  tokens. A subagent lease is acquired before the child starts, retained until
  the parent takes over the completion turn (with the existing 30-second grace
  as a bounded fallback), and released immediately on root shutdown or
  replacement, so an old session generation can never release or retain a new
  session's hold.
- **CI caches package extension builds.** The package CI job caches PiG cells
  and toolchains plus Cargo registry, git and shared target directories, keyed
  by the installed PiG and Go/Rust toolchain versions, and a second warm
  validation proves cached cell entries are reused unchanged. Pull requests
  restore only and never save an executable cache.

## [0.6.1] - 2027-01-01

- **Bare `danger-full-access` spawns inherit the session helper PATH.** The
  bare spawn now builds its environment from the launch spec's own session
  `RunnerConfig` instead of the default configuration, so the agent helper
  directory and the userland applets lead the child PATH exactly as they do
  in confined spawns. PATH normalization collapses duplicate and
  case-variant PATH entries to one effective key for both backends and keeps
  per-instance configurations isolated; regression tests cover the
  production spec builder and bare child spawn.
- **Confined spawns give their child immediate stdin EOF.** The mxc backends
  only close the untaken stdin pipe inside `wait()`, which the watcher
  defers until after an external exit notification, leaving commands that
  read stdin (for example `rg` without a path or `cat`) blocked forever. The
  confined spawn now drops the stdin pipe right after spawning, matching the
  bare backend's null stdin.
- **WSL jobs pass the payload path as a bootstrap argument.** The bootstrap
  script takes the payload JSON path as its positional argument instead of
  `PIG_WSL_PAYLOAD` in the environment, so the payload path no longer needs
  WSL environment forwarding. The command itself still never appears on the
  `wsl.exe` command line.
- **Fleet inspector width calculations expand tabs like pi-tui.** Visible
  tabs measure and wrap as pi-tui's fixed three-space expansion while ANSI
  escape sequences stay intact, so a tabbed fleet row no longer overflows
  and loses its right border when the host clips it.

## [0.6.0] - 2027-01-01

- **Session-instance isolation for PiG gh-839 shared cells.** The Go link now
  has reference-counted per-session endpoints (permissions, subagents and pwr
  share the same logical session safely; different sessions never close or
  dispatch into each other), permission policy/override state is per-session,
  and the subagent runtime unregisters and clears its host context on shutdown
  and re-arms a fresh generation on replacement. Child disposal is bounded and
  concurrent during parent shutdown, completion-notifier batches are cancelled
  on reset/replacement, same-session reload preserves a root permission override
  while a new logical session resets it, and async permission operations are
  fenced by session generation. The Rust kcode-shell extension scopes its job
  registry, link, permission state, status events, background-hint refcount,
  runner configuration (`shellPath`/userland/helpers) and policy engine per
  extension instance; its status event worker exits on uninstall so reinstalling
  starts exactly one fresh worker. Fleet inspector open state, run lookup and
  inspect temp-snapshot ownership/cleanup are scoped to the owning runtime so
  sibling sessions cannot block, resolve into, or clean up each other's
  inspector state.

- **Deadline handoff is useful by default.** `checkpointBeforeDeadlineMs` now
  defaults to `180000` (3 minutes) when omitted while preserving explicit valid
  values and the existing short-timeout guard. At the checkpoint the runtime
  stops the child's kcode-shell jobs itself through a bounded child link
  operation/event path (generation- and instance-safe), then steers the child
  to make no further tool calls and return a concise handoff (changed files,
  build/test state, remaining work, commit/PR state). A returned handoff is
  preserved as the run result/notification; an unresponsive child still times
  out at the hard deadline. Applies to launches and resumes.
- **Subagents run as SDK child sessions.** New runs create child sessions with
  the Go extension SDK's `ctx.CreateAgentSession`, owned by an
  `AgentSessionRuntime`; no new `pig --mode rpc` process is started. Active
  steering and follow-ups reuse one child session, `resume` opens its persisted
  session, and live children are disposed with `session_shutdown`. The public
  subagent tool action surface and completion notices are unchanged.
- **Structured launch spec and sidecar v2.** Agent model/thinking/tools/system
  prompt/extensions translate into structured session and resource options
  (nil and explicitly empty tool sets stay distinct). The sidecar persists a
  backend-neutral launch spec; legacy v1 RPC runs remain viewable but `resume`
  refuses them explicitly rather than silently changing their semantics.
- **Session-log provenance replaces per-child environment mutation** for SDK
  children: run id, immediate parent session id, role and depth are persisted
  as SessionManager parent metadata plus a non-model custom entry before
  BindExtensions, and read at child session initialization (environment
  provenance remains for legacy RPC children). Fleet, notifier, background
  gate, session identity and concurrency state are scoped per extension
  instance for PiG gh-839 shared-cell compatibility.
- **Default-tier subagents select the host's configured default model**, even
  when forked from a session with another saved model; reasoning-tier and
  resume's persisted-child-model behavior are preserved. `whoami` now recomputes
  the policy and identity from the child's resolved model and replaces stale
  identity sections.

## [0.5.7] - 2027-01-01

- **Completion gates wait for the child to settle cleanly.** A background task
  finishing while the child is idle no longer releases the parent immediately;
  the gate now waits for the child's notification-triggered turn to start and
  settle with no background tasks still running, so the child handles its own
  task notification and the parent receives the resulting answer.

## [0.5.6] - 2026-12-31

- **Completion gates wait out long-running background tasks.** A child's
  `bg-tasks-wait` timeout is now renewed while tasks are still running instead
  of releasing the parent's notification early. Cancellation by the parent
  run's overall deadline is now reported as a timeout failure rather than a
  completed run.
- **Releases wait for CI.** The Release workflow now publishes only after the
  tag's `ci` workflow run completes successfully.

## [0.5.5] - 2026-12-31

- **Resumed subagents keep the background-task completion gate.** Restoring a
  session's subagent sidecar now copies the child's pinned session id into the
  restored child request, and `resume` backfills it from the run's launch
  record. Previously a subagent resumed after a session reload omitted that id,
  so the parent skipped the `bg-tasks-wait` gate and was notified while the
  child's background tasks (for example a CI watch) were still running.

## [0.5.4] - 2026-12-31

- **Permission policy is owned by `kcode-agent` and mirrored through the
  agent hierarchy.** `/permissions <mode>` now round-trips to the session's
  agent; the root agent holds the override and publishes `mode`/`source`/
  `revision` to its shell. A delegated child agent fetches its parent
  agent's policy at session start and follows live changes over a persistent
  `role: "policy"` link subscription, recursively rebroadcasting to its own
  children. The shell keeps no local override and enforces only the
  published policy (config remains the pre-answer fallback).
- **Escalations already covered by policy auto-approve.** An agent whose
  authoritative mode already grants the requested level returns an approval
  without opening the root dialog, so a child's stale escalation to
  `danger-full-access` no longer prompts when the parent is already
  `danger-full-access`.

## [0.5.0] - 2026-12-27

Two extensions named `kcode-agent` and `kcode-shell`, a permission model
reduced to the sandbox's modes, and a slimmer subagents part:

- **The extensions are renamed.** `extensions/pig-kcode` becomes
  `extensions/kcode-agent` (identity `kcode-agent`; its `pigpwr` package
  renamed `pwr`) and `extensions/pig-bg-tasks` becomes
  `extensions/kcode-shell` (identity `kcode-shell`, crate `kcode-shell`);
  the npm Package keeps the name `pig-kcode`. `pi.extensions`, `files`, CI
  and the docs follow.
- **The permissions part is now the sandbox's three modes** —
  `read-only`, `workspace-write`, `danger-full-access`, read from
  `<config-root>/agent/sandbox.json` (default `workspace-write`, fail-safe
  on any bad shape). It publishes the mode on `agent:permission` at session
  start and answers `agent:permission.request`, and it owns the prompts:
  `agent:permission.ask` from the shell is answered on
  `agent:permission.answer` after an *Approve*/*Deny* dialog in the session
  with the UI. Pigpen's `pi-permission-system` rule engine (wildcards, the
  `tool_call` gate, session grants, `yoloMode`, ~7.8k lines with its tests)
  is deleted — the modes are the whole model now.
- **The shell's link is gone.** `core/src/link` and `policy::inherit`
  (parent/child policy mirroring, the ask relay, the local dialog) are
  deleted with them; the shell takes its mode from the agent extension over
  the Package's link (`sandbox.json` remains its default until the first
  answer and the config for its other settings) and its escalation asks ride
  the link to the agent's prompt, failing closed on a missed answer.
  `/permissions` (the rename of `/sandbox`) still overrides the mode per
  session.
- **Permission prompts time out, denying by default.** A prompt nobody
  answers gives up after `promptTimeoutSeconds` in `sandbox.json` (default
  120s, capped at 240s so it always answers before the shell's own 300s ask
  deadline) and denies with `timed out after <n>s with no answer`; an answer
  that arrives later lands where nothing reads it. The dialog runs on its
  own goroutine so the wait can time out, and every other non-answer (no UI,
  escape, dialog error) still denies as before.
- **The subagents' event bridge is removed.** The two channels
  (`pi-subagents:event-to-parent:v1`, `pi-subagents:event-to-child:v1`),
  their envelope, the emitters and the link's event wiring go with it. The
  parent link itself stays — hello, the op channel and `sendToChild` as a
  generic parent↔child channel — with the child refusing any operation by
  name until one is defined.
- **Subagents run with exactly the parent's tools.** Every launch captures
  the session's active tools and passes them with `--tools`, so a child has
  the tools the parent agent has — the agent definition's frontmatter
  `tools:` only applies when the session's set cannot be read, and the
  output instruction's write/read-only wording follows the same effective
  set. The shell's `/sandbox` command is renamed `/permissions`.
- **The `pig-bg-tasks` name is gone from the running system.** The status
  channels are `kcode-shell:status` / `kcode-shell:status.request`, the
  engine crate is `kcode-shell-core`, and comments, log paths, cache dirs
  and test keys say kcode-shell too; only the provenance history and the
  upstream repository links keep the name they came from.
- **A completion notice waits for the child's background tasks.** The
  parent queries the settled child over the parent link (the `bg-tasks`
  op, whose replies now carry data) from the child's `kcode-shell:status`
  snapshot and polls until the count reaches zero — bounded at 10 minutes,
  and returning at once for a child it can no longer reach — before the
  child is stopped and its notice reaches the parent's model. The child's
  system prompt carries the matching contract: kill every background task
  before you complete.
- **The license is consolidated.** Every xoviat project in the Package —
  pig-kcode, pig-pwr, pig-whoami and pig-bg-tasks — is one author's and is
  credited once; Pigpen's ported portions keep their credit.
- **The event bus between the two extensions is replaced by the Package's
  persistent link.** kcode-shell (the client — `uds_windows` over winsock
  AF_UNIX on Windows, std's UnixStream elsewhere) dials this session's
  kcode-agent server at the link path both halves derive from the session
  id alone; the subagent children dial the same server, and every peer
  keeps one connection open for the session. The mode, the escalation asks
  and their verdicts, and the task status all ride it as link events,
  replacing `agent:permission*` and `kcode-shell:status*` over
  `pi.events` — the link itself moved out of `subagents/` into its own
  `link` package (path, server, child dialer, data-carrying op replies, and
  the event tunnel the Go half dispatches).
- **The model can ask for a greater privilege level at any time.** The
  denial-first gate is gone: `sandbox_permissions` on a shell command
  always reaches the approval dialog — no prior denial required — and the
  ledger module, its record/forget plumbing and the "fields were ignored"
  feedback are deleted with it.
- **kcode-agent is one program with one factory.** The per-part standalone
  constructors (`whoami.New`, `pwr.New`, `permissions.New`,
  `subagents.New`, which built `pig-whoami` / `pig-pwr` / `agent` /
  `pi-subagents` extensions that nothing called) are deleted: the package
  root's `Extension()` is the only factory a build loads, so exactly two
  extensions register — `kcode-agent` and `kcode-shell`. The fake-host
  tests build theirs through an exported test-only helper instead.
- **The two host-dependent tests skip in a sandbox.** The Windows registry
  FFI test probes an `HKCU` create first, and the tree-kill test probes
  `tasklist` first: a host that denies registry writes or hides its process
  list (the sandbox the package's tests may run under) skips them with a
  `skip:` line instead of failing, while a healthy host — CI included —
  runs them for real.

## [0.4.0] - 2026-12-27

The Package gains a second extension:

- **pig-bg-tasks (Rust) joins the Package**: the history of
  [xoviat/pig-bg-tasks](https://github.com/xoviat/pig-bg-tasks) filtered to
  what ships here (`extensions/pig-bg-tasks/**` and `.cargo/config.toml`) is
  merged in; `pi.extensions` now lists both extensions and the manifest's
  description and keywords follow. CI grows a `rust` job — stage the pinned
  `pig-sdk` from `MichaelKinsy/PiG@v0.5.3` where `.cargo/config.toml` points,
  then build and test the `core` crate and the extension on ubuntu and
  windows (installing the Git for Windows RC the Windows specs run against) —
  and the package job's `pig install --validate-only` builds both extensions.
  `target/` joins `.gitignore`.

## [0.3.0] - 2026-12-26

A simpler subagents part, its models tied to pig-whoami's tiers, and a CI
matrix without macOS:

- **No enable step**: `subagents_enable` is gone — the tool, its schema entry,
  the session-start deselection and the before-agent-start injection. The
  `subagent` tool is registered and available from the first prompt.
- **Background runs only**: every `subagent` launch detaches and returns the
  `Async: <agent> [<id>]` receipt — the foreground result path is deleted,
  and deadline failures, output references and progress records surface
  through the run's `status` action and the completion notification.
- **Tools and options removed**: `bg_wait`, `subagent_supervisor` and
  `contact_supervisor` are no longer registered, and with them the whole
  question channel goes — the `reply` action, the parked-question plumbing
  and the link's question opening (the parent link now carries the event
  bridge and the hello/op channel only). The `async`, `output` and
  `outputMode` call options are gone from the schema and refused as unported
  when a call sets them; an agent's own `output`/`outputMode` frontmatter
  still binds the answer to a file, and `context` stays a call option.
- **Two model tiers, configured through pig-whoami**: `model` (the call's
  parameter or the agent's frontmatter) may only be `reasoning` or `default`
  (the empty string and the legacy `inherit` mean default). `reasoning`
  spawns the `reasoningModel` the pig-whoami config names — pig-whoami gains
  that field and an exported `ReasoningModel(ctx)` — and `default` spawns
  pig's own default model with no `--model` flag. Arbitrary provider/id
  models, the model-thinking suffix, and the `subagents.defaultModel` /
  `agentOverrides.<name>.model` settings are gone (a settings file that names
  a model is now an ignored unknown key).
- **`thinking` is a launch parameter**: the parent passes `thinking`
  (`off`/`minimal`/`low`/`medium`/`high`/`xhigh`/`max`) on the call and it
  overrides the agent's own for that run; the frontmatter and the
  `defaultThinking`/`agentOverrides` settings remain as the fallback.
- **`workflowScript` removed entirely**: the option is gone from the tool's
  schema, so a call that sets it gets the generic unported-option refusal;
  `workflow` and `workflowScriptPath` keep their workflow refusal.
- **Rex pane support removed**: `rexpanes.go`, its tests and the `rexPanes`
  setting are gone — `paneHostFor` runs Herdr Desktop panes only (the unused
  runner goes with them).
- **The `/run-chain` command is removed** (a port addition — the original
  runs chains through its scripted workflows, which the port refuses): with
  it go the chain runner (`runChain`, `chainTask`, `findChain`), the
  `.chain.md` parsing and discovery, and their tests. The original's
  `chain`/`chainDir`/`chainName` tool parameters stay refused.
- **Herdr panes ride the background run**: `paneHostFor`'s runner is passed
  into the detached launch (the foreground runner it used to attach to is
  gone), so `herdrPanes: true` still shows the child's TUI live.
- **CI drops macOS**: the hosted macOS runners are not acquired reliably (gh
  issue — jobs die with "not acquired by Runner"), so the matrix is ubuntu +
  windows; the macOS-specific test fixes from 0.2.0 remain.

## [0.2.0] - 2026-12-26

The four extensions become **one extension**, still one Package:

- The four trees move under `extensions/pig-kcode/` as one Go module
  (`github.com/xoviat/pig-kcode`): `pigpwr/`, `whoami/`, `permissions/` and
  `subagents/` keep their Go packages, tests and identities; the four
  per-extension `go.mod`s merge into one (SDK `v0.9.0`, PiG `v0.9.6` for the
  rpc children, and the `pitui` `replace` + `go.work` moved up a directory).
- Each part's factory gains a `Register(e *sdk.Extension)`; the new root
  `extension.go` is the single factory the Package loads —
  `sdk.New("pig-kcode")` with all four registered in the order `extensions/*`
  used to resolve alphabetically (pig-pwr, pig-whoami, pi-permission-system,
  pi-subagents). The SDK dispatches an event to every handler it holds, so
  tools, commands, renderers and handlers behave exactly as they did as four
  extensions; the shared surface is only the name `pig-kcode`, which both
  ports' refusal texts already carry.
- `pi.extensions` is now `["extensions/pig-kcode"]`; `npm test` and
  `npm run vet` run the whole module in one command; CI tests and vets the
  single module (plus `pitui`) and builds the one extension with
  `pig install --validate-only ./extensions/pig-kcode`.
- `pi-permission-system`'s refusal test reads the Package name from
  `../../../package.json` at the new depth; it still pins the refusal text to
  `pig-kcode`.
- A root `extension_test.go` constructs the combined factory, which is where
  a duplicate tool, command or event registration would surface.

## [0.1.0] - 2026-12-26

First release of pig-kcode: one Package combining four extensions that used to
live in separate repositories.

- **pig-pwr 0.3.0** — keep the machine awake while a run is active (or
  pig-bg-tasks reports a busy task), with the platform backends, the combined
  hold reasons and the `⚡` status line, unchanged from
  [xoviat/pig-pwr](https://github.com/xoviat/pig-pwr).
- **pig-whoami** — the `before_agent_start` prompt rewrite that keeps only the
  active tier's model-policy section and appends the model identity, unchanged
  from [xoviat/pig-whoami](https://github.com/xoviat/pig-whoami), except that
  its module now requires `github.com/MichaelKinsy/PiG/extensions/sdk v0.9.0`
  (with a `go.sum`) instead of `v0.0.0`, so `go test ./...` resolves outside
  pig's staged build and the tests run in CI. Pig still resolves the SDK it
  stages at build time.
- **pi-permission-system 0.1.1** — the allow/ask/deny rule engine and the
  `tool_call` gate, from Pigpen's `components/permissions` extension directory
  only (its history, not the rest of Pigpen's).
- **pi-subagents 0.5.0** — agents, chains, the subagent tool's actions, async
  runs and the fleet views through a child `pig --mode rpc` process, from
  Pigpen's `components/subagents` extension directory on the
  `subagents-rpc-children` line, so the `pig --mode rpc` / `rpcclient` child
  changes are included. Its `replace` and `go.work` now point at the vendored
  `pitui/` (a snapshot of Pigpen's `components/pitui`, without history) at the
  repository root instead of `../../../pitui`.

Packaging changes against those sources:

- `package.json` is the pig-pwr manifest renamed to `pig-kcode`, with
  `repository`/`bugs`/`homepage` pointing at
  <https://github.com/xoviat/pig-kcode>, `pitui` added to `files`, and
  `test`/`vet` scripts covering all four extensions.
- CI runs the test matrix (ubuntu, macos, windows), `go vet` over every module
  including `pitui`, pig-pwr's backend cross-compiles, then
  `pig package validate`, `pig install --validate-only` for each extension and
  `npm pack --dry-run`.
