# Changelog

All notable changes to the **pig-kcode** Package. The component extensions
keep their own release histories in git (see README, *Provenance*).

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
