# pig-pwr

Keep the computer awake while a Pig run is active — an agent turn, or a
background task pig-bg-tasks is still running — so an automatic idle sleep
cannot interrupt work that is still going. Released the moment Pig goes idle
*and* pig-bg-tasks reports nothing running — and on every exit path, so the
machine sleeps normally once the agent is gone.

A PiG extension written in Go, published to npm as a PiG Package.

## Platform support

| Platform | Backend | System sleep | Display keep-alive |
|---|---|---|---|
| Windows | `SetThreadExecutionState` (kernel32) | yes | yes (`display = true`) |
| macOS | `caffeinate -i` (`-d` with `display`) | yes | yes (`display = true`) |
| Linux | `systemd-inhibit --what=sleep:idle` | yes | no (logind has no display inhibitor; a `display` request is dropped with one warning) |
| anything else | none | no-op | no-op |

Every backend fails soft: a missing tool or an unsupported OS logs one warning
at `session_start` and the extension stays a no-op. pig-pwr never breaks the
run it watches.

## Install

From npm, once published:

```bash
pig install npm:pig-pwr
```

From a checkout:

```bash
pig install ./pig-pwr            # records it in your settings
pig -e ./pig-pwr/extensions/pig-pwr   # or load it for one run
```

Then start a session (or `/reload`) and check the footer: while a run is
active — or pig-bg-tasks reports a running task — the status line shows the
`⚡` icon, and it clears once everything has settled and the 30-second
release grace has elapsed.

A Go extension builds on first use, so the host needs a Go toolchain
(`pig setup go` installs one). Later loads come from the build cache.

## Settings

Optional, read from the effective settings object (global or project) under the
top-level `pig-pwr` key:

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
break a session.

## Behavior contract

| Trigger | Action |
|---|---|
| `session_start` | arm the mechanism; warn once when this OS has no backend; subscribe to pig-bg-tasks' status event bus for this session |
| `agent_start` | add the run as a hold reason: block idle system suspend (and display, if enabled) |
| `agent_settled` | drop that reason (a run settles on abort and error too) |
| `pig-bg-tasks:status busy=true` (subscription) | add pig-bg-tasks' busy state as a second hold reason |
| `pig-bg-tasks:status busy=false`, or no status within 30 s of a probe | drop that reason; the run's reason is untouched |
| last reason down | release after a 30-second grace; a reason coming back inside the window cancels the release |
| `session_shutdown`, `/reload` | stop the subscription, clear every reason (immediately — no grace), and join the owner goroutine |
| process exit | the OS clears it: Windows drops the thread's state, macOS/Linux children watch the extension's pid and exit with it |

"Working" means a run is active, `agent_start` → `agent_settled`, including
long tool executions — **or** pig-bg-tasks has at least one task running. The
two reasons are combined before they reach the platform: releasing one never
releases the other, and only the last reason down lets the machine sleep — and
only after a 30-second grace. A background task's completion drops the task
reason and queues the resume turn that re-takes the run reason milliseconds
later; releasing instantly raced that resume and let the OS commit to an idle
sleep inside the gap (suspending the resume's request in flight), so the hold
now survives the window and a reason returning inside it cancels the release.
`session_shutdown` releases immediately: a session that is over has no resume
left to protect.

## pig-bg-tasks busy-watch

The background-task reason comes from the pig-bg-tasks plugin's **status
event bus** — the `pi.events` channels that replaced its link socket's
`watch-tasks` operation — and **the subscription itself is the
detection**, exactly as the link's was: pig-pwr never inspects installs or
version numbers.

Two channels carry it, named after the plugin that owns them (one bus is
shared by every extension of the session):

| Channel | Direction | Carries |
|---|---|---|
| `pig-bg-tasks:status` | pig-bg-tasks → pig-pwr | busy-state flips, the session's initial status, and the answer to a request |
| `pig-bg-tasks:status.request` | pig-pwr → pig-bg-tasks | "what is the status now?" |

1. At `session_start` pig-pwr subscribes to `pig-bg-tasks:status` and
   waits one interval — 500 ms — before asking anything: pig-bg-tasks
   emits a status of its own from its own `session_start`
   (`cause:"session-start"`), so in the common case it speaks first. A
   request can only be answered *as another event* (the bus is
   fire-and-forget: an emit returns no value), so from then on pig-pwr
   emits `pig-bg-tasks:status.request` every 500 ms for up to 30 s — the
   order of the two `session_start`s is the host's to choose, and a plugin
   that starts later is caught by the retries.
2. The first status to arrive is the snapshot: a task already running
   counts from that moment, and every status after it adds or drops the
   reason. A status also proves the plugin is there — it answers the
   keepalive below.
3. Nothing arriving within the window means no background-task hold and
   nothing else changes: no plugin in this session, or one too old for the
   status event bus (pig-bg-tasks < 0.4.0). The reason is written to the
   extension log the host keeps (`PIG_EXT_LOG`) — never stderr, which the
   host forwards onto the terminal the TUI is drawn on — the run's hold is
   unaffected, and pig-pwr stays exactly as it was before.
4. A fire-and-forget bus has no disconnect to notice: an emit with no
   listener does nothing and reports nothing, so there is no EOF like the
   link's to end the subscription on. While the hold is up pig-pwr proves
   the plugin is still there instead — **10 minutes without a status costs
   another request, and 30 seconds without an answer releases the hold**;
   any status received resets both. A busy state nobody can retract must
   not keep the machine up, and a status that arrives later takes the
   reason again, so a plugin that comes back is not missed.

`internal/bgtasks` speaks that protocol behind a `Bus` interface the
extension adapts from the SDK, so its tests drive the handshake, the
keepalive and the release against a fake bus without a host. To watch it
against a real session, load the extension with pig-bg-tasks installed and
start a background task: the `⚡` footer line appears while it runs and
clears 30 s after the last one ends; without the plugin the extension log
records `pig-bg-tasks busy-watch inactive:` and why.

## What it does not do

- It resets the idle timer and blocks *automatic* suspend. It does not override
  user-initiated sleep, lid close, or power policy.
- No forced-awake override: once Pig is idle, the machine sleeps normally.
- The hold is per-process-lifetime: a `pig` that is SIGKILLed still releases
  within seconds on macOS and Linux (the child watches the pid), and
  immediately on Windows (the state lives on a thread that dies with it).

## Development

```bash
npm test                                  # keeper/reasons/bus tests (offline)
npm run vet
go -C extensions/pig-pwr vet ./internal/...          # same as npm run vet

# cross-compile every backend from any host
for t in windows/amd64 darwin/arm64 linux/amd64 freebsd/amd64; do
  GOOS=${t%/*} GOARCH=${t#*/} go -C extensions/pig-pwr build ./internal/...
done

pig install ./extensions/pig-pwr --validate-only --json   # build + register check
pig package validate . --json                             # Package manifest check
```

Layout:

```text
package.json                      # npm Package: keyword pig-package, pi.extensions
extensions/pig-pwr/               # the Go extension (identity: pig-pwr)
  extension.go                    # factory: event wiring, combined hold, status
  taskwatch.go                    # pig-bg-tasks status subscription + reader, SDK bus adapter
  internal/awake/                 # platform backends + keeper goroutine
    keeper.go                     # the one goroutine that may touch the OS
    engine.go                     # arm/acquire/release/stop, fail-soft
    reasons.go                    # combine run + task reasons into the one hold
    platform_windows.go           # SetThreadExecutionState on a locked OS thread
    platform_darwin.go            # caffeinate child + pid watch
    platform_linux.go             # systemd-inhibit child + pid watch
    platform_other.go             # probe fails, everything no-ops
    awake_test.go                 # call-sequence tests with a fake backend
    reasons_test.go               # reason-combination contract
  internal/diag/                  # diagnostics → extension log (PIG_EXT_LOG), never stderr
  internal/bgtasks/               # the pig-bg-tasks status-bus subscription client
    bgtasks.go                    # request/reply handshake, status stream, liveness probes
    bgtasks_test.go               # fake bus: handshake, keepalive, release, refusal, absence
```

## Publish

```bash
npm test && pig package validate .
pig package publish . --to npm            # dry run: validates and shows npm's tarball
pig package publish . --to npm --yes      # npm publish, your .npmrc and scripts apply
```

Plain `npm publish` works too; `prepublishOnly` runs the tests and
`pig package validate` first. The package carries the `pig-package` keyword, so
the pi-in-go.dev catalog picks it up on its next daily build. Add
`repository`/`bugs`/`homepage` to `package.json` before enabling npm trusted
publishing (provenance needs a repository).

## License

MIT
