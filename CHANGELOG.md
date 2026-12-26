# Changelog

All notable changes to the **pig-kcode** Package. The component extensions
keep their own release histories in git (see README, *Provenance*).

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
