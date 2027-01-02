# Refactor: session activity leases and explicit subagent completion handoff

Status: implemented in the working tree for parent review (not committed).

## 1. Purpose

Replace the growing collection of activity-specific keep-awake booleans, controllers, tokens, and completion timing rules with two focused mechanisms:

1. a generic, session-scoped activity-lease coordinator; and
2. an explicit subagent completion-handoff state machine.

The refactor must preserve the behavior established by the narrow fix: the **parent** session remains awake from before an async subagent launches until its result has been handed to a parent agent turn, including child disposal and completion batching. It must also preserve the existing 30-second grace as a bounded fallback, immediate release on root shutdown, and per-extension-instance isolation under PiG gh-839.

This is an architecture refactor, not a new power-management policy and not a release request.

## 2. Background and problem

The current implementation has separate representations for each activity:

- `ReasonRun` for the current agent turn;
- `ReasonTasks` for kcode-shell jobs;
- `ReasonWorkers` for detached subagents;
- a `WorkerWake` controller with its own session pointer and active count;
- per-run `workerToken` values in `subagentRuntime`;
- completion-notifier timing that releases the worker token after send or queue, relying on the grace period for parent takeover.

This is correct for the current three activity sources, but every new asynchronous source would require another enum branch, controller, token lifecycle, and replacement/shutdown implementation. Ownership is spread across `pwr/extension.go`, `pwr/internal/awake/reasons.go`, `subagents/worker.go`, `subagents/async.go`, `subagents/runtime.go`, and `subagents/notify.go`.

The distributed lifecycle has already produced two defects:

- no parent hold existed between child disposal and the parent's triggered completion turn; and
- replacing a `Reasons` instance could leave the shared engine held by the old instance.

The desired end state should make these ownership errors difficult to reintroduce.

## 3. Goals

- One generic lease API for agent runs, shell tasks, subagents, and future activities.
- Idempotent lease close and correct concurrent reference counting.
- Session-generation ownership: stale closes are harmless and old generations cannot release or retain a new session's hold.
- Atomic old-generation cleanup on session replacement; immediate cleanup on root shutdown.
- A single place that computes the combined hold, display flag, status change, grace timer, and engine transition.
- An explicit subagent handoff lifecycle that normally ends on parent `agent_start`, not merely on notice queueing or a timer.
- No zero-hold interval when a completion handoff changes from worker ownership to parent-run ownership.
- Deterministic unit and host-level tests without sleeping the computer.
- Preserve public registration compatibility where practical and preserve all user-visible subagent notification text and management behavior.

## 4. Non-goals

- No Windows away mode and no changes to the required `ES_CONTINUOUS | ES_SYSTEM_REQUIRED` policy.
- No attempt to override explicit user sleep, lid close, or power-button actions.
- No actual suspend/resume testing.
- No optional Windows resume-notification work in this refactor; it may be specified separately later.
- No PiG host changes. In particular, do not require a new host `turn_queued` event.
- No changes to SDK child-session creation, model selection, sidecar formats, or child-disposal API.
- No rewrite of the fleet, inspector, permissions, link, or kcode-shell job registry.
- No version bump, tag, npm publication, or release.

## 5. Invariants

These invariants are acceptance requirements, not suggestions.

1. **Parent ownership:** an async worker is covered by a parent-session lease before its child goroutine/session can start.
2. **Continuous hold:** there is no interval with zero leases between worker launch and parent takeover or bounded fallback.
3. **Independent activities:** closing one lease never releases another active lease.
4. **Idempotence:** closing a lease more than once has no additional effect.
5. **Generation safety:** a lease from an old generation cannot change the new generation's engine, status, counts, timers, or handoffs.
6. **Replacement cleanup:** all leases and pending handoffs belonging to the old generation are invalidated and the old engine hold is cleared. Cleanup must not clear a newly published generation.
7. **Shutdown cleanup:** root `session_shutdown` releases immediately and prevents later acquisition into the dead session.
8. **Grace:** the existing 30-second release grace remains for ordinary last-lease release and handoff fallback. A reason returning during grace cancels release.
9. **Explicit handoff:** a queued or sent subagent notice retains its worker lease until parent takeover is observed, unless the parent is already active or delivery fails/cleans up.
10. **Batching:** every notice in a grouped completion batch retains its own lease until that batch is handed off or cleaned up.
11. **No notification regression:** successful completions retain the 150 ms debounce and 1 s maximum batch wait; failed/stopped/paused notices bypass success batching; message formatting is unchanged.
12. **Fail soft:** unsupported platforms and disabled pwr settings never break an agent run or subagent.
13. **Instance locality:** no package-global mutable session, lease, worker, notifier, or handoff state.

## 6. Generic activity-lease design

### 6.1 Ownership and API

Keep platform mechanics in `pwr/internal/awake`. Replace activity-specific boolean fields with a lease coordinator (name may vary, but its responsibilities may not be split again by activity type).

A suitable public boundary from `pwr` to the composed extension is conceptually:

```go
type ActivityKind string

const (
    ActivityRun     ActivityKind = "run"
    ActivityTasks   ActivityKind = "tasks"
    ActivityWorkers ActivityKind = "workers"
)

type Lease interface {
    Close() // idempotent
}

type ActivityController interface {
    Acquire(kind ActivityKind, owner string, display bool) Lease
}
```

`owner` is diagnostic and must not be used as a global map key. Each successful acquisition returns a distinct lease. Callers that must acquire only once per logical operation retain that lease for the operation's lifetime.

The subagents package should depend on a small local interface rather than concrete pwr types, avoiding an import cycle. The root `kcode-agent` factory constructs the per-extension-instance controller and passes it to subagents. Preserve the existing `Register` functions as compatibility wrappers; a new `RegisterWith...` options form is acceptable.

### 6.2 Coordinator state

Each logical session generation owns a coordinator containing:

- its generation and session context/status callback;
- the shared platform engine;
- a map of live lease IDs to lease metadata;
- counts by activity kind for diagnostics and effective display computation;
- combined held/display state;
- one grace timer and timer generation;
- a closed flag preventing new acquisition after cleanup.

A lease has a unique identity, coordinator/generation pointer, kind, owner, display flag, and idempotent close. Closing removes only that lease from its originating coordinator.

Do not use separate `run`, `tasks`, and `workers` boolean/display fields. Counts or aggregated lease metadata must drive the combined state.

### 6.3 Engine and status transitions

While at least one live lease exists:

- cancel any pending grace release;
- acquire/reassert the engine if needed;
- compute display as the OR of live leases' display flags;
- rearm if the effective display changes;
- keep the status icon visible.

When the last ordinary lease closes:

- start the existing 30-second grace;
- keep the hold and status during grace;
- release only if no new lease appears and the timer generation still matches.

On replacement or root shutdown:

- mark the old coordinator closed;
- detach all leases and pending timers;
- release its engine hold immediately;
- clear its status;
- make every old lease close a no-op.

### 6.4 Session replacement ordering

The pwr controller may point at only the current coordinator. Replacement must serialize acquisition and publication:

1. lock the controller and detach the old coordinator, preventing new acquisitions into it;
2. close/clear the old coordinator and its engine hold;
3. construct the new coordinator;
4. publish the new coordinator and unlock;
5. continue normal session initialization.

No order may allow an old coordinator's cleanup to release a lease acquired in the new coordinator. Stale releases after publication are no-ops.

Root shutdown remains immediate. Do not restart an engine after terminal process shutdown; ordinary in-place session replacement must nevertheless leave the new coordinator functional.

### 6.5 Adoption by existing activity sources

- `agent_start`: retain one run lease for the current generation; repeated starts must not leak duplicates.
- `agent_settled`: close that run lease.
- kcode-shell `busy=true`: retain one task lease; `busy=false`, watcher stop, or disconnect closes it.
- async subagents: acquire one worker lease per active run before launch/resume and transfer its ownership into completion handoff at settlement.

The task watcher and agent event handlers should use the same lease API as subagents. Activity kind remains useful for diagnostics and tests, not for bespoke lifecycle logic.

## 7. Explicit subagent completion handoff

### 7.1 State machine

Represent each detached run's completion ownership explicitly:

```text
Launching/Running
    -> Settled
    -> NoticeQueued
    -> NoticeSent
    -> ParentStarted
    -> Closed
```

Alternative terminal paths include `NoticeFailed`, `NoNoticeRequired`, `GenerationClosed`, and `FallbackClosed`. The implementation may use a smaller representation if it preserves every transition and race described below.

A run's worker lease belongs to this lifecycle. It is not released merely because the child settled or a success was appended to the debounce batch.

### 7.2 Settlement and disposal

At terminal settlement:

1. mark the run settled and construct its completion item, including its worker lease;
2. transfer the lease to the notifier/handoff owner before child disposal can release the child's own pwr;
3. queue or send the completion without waiting for a wedged child shutdown;
4. dispose the child through the existing bounded, generation-safe path.

Notice scheduling should precede potentially blocking disposal, or disposal must otherwise be decoupled so it cannot delay notice delivery. Preserve the existing disposal timeout and all session/output content.

For `noticeKind == ""`, no completion turn is needed: close the worker lease after the owning synchronous path no longer needs it. The parent's existing run lease normally covers this case.

### 7.3 Parent activity tracking

Subagents must observe parent `agent_start` and `agent_settled` to know whether delivery can complete immediately or needs a pending handoff.

On `agent_start`:

- the pwr run lease must be acquired before subagents closes pending worker leases (registration order already supports this; encode it in a test);
- mark all eligible pending handoffs for that generation as `ParentStarted`;
- close their worker leases only after the parent run lease is active.

On `agent_settled`, update parent activity state without closing unrelated workers.

If the parent is already active when `sendMessage` succeeds, the notice joins an already held run and its worker leases may close immediately. If the parent is idle, retain them until the next parent `agent_start`.

### 7.4 Send reentrancy and failure

Register a pending handoff **before** calling `sendMessage`, because the host may start the parent turn reentrantly or on another goroutine before the send call returns.

The state machine must tolerate `agent_start` arriving:

- before send returns;
- immediately after send returns;
- during a grouped batch; or
- after the fallback timer has started.

After the handoff is closed, later send returns must not resurrect or double-release it.

On send error, nil sender, stale generation, or replacement, close the pending handoff through the bounded fallback/cleanup path. Never leak a lease because the host did not start a turn.

### 7.5 Batching

A batch owns a list of completion items and their leases. Debounce and max-wait timers control only message delivery; they do not release leases.

When a batch is sent:

- if the parent is active, hand off all included leases;
- otherwise retain the batch as pending until parent start;
- if the batch cannot be sent, clean up every included lease exactly once.

A run completing while another worker remains active must not affect the other worker's lease.

### 7.6 Bounded fallback

Use the existing 30-second grace, or an equivalent single bounded fallback coordinated with it, for a sent notice whose parent turn never starts. Fallback must:

- be generation-safe;
- close every affected lease once;
- tolerate a late parent start without reacquiring or double-releasing;
- never keep the machine awake indefinitely because a host event was lost.

The fallback is not the normal success path. Tests must demonstrate explicit parent-start handoff before the fallback expires.

## 8. Compatibility and migration

Perform the refactor in two reviewable stages, whether in one commit or separate commits:

1. **Lease coordinator:** adapt run/tasks/workers to generic leases and remove activity-specific boolean/controller/token duplication. Behavior and tests remain green.
2. **Completion handoff:** move worker-lease ownership into the explicit notifier state machine and remove queue-only release semantics.

Keep compatibility wrappers for existing `pwr.Register` and `subagents.Register` callers. The composed root factory should use the new controller internally. Existing test-only exports may be updated when the production path is covered directly.

Remove obsolete `ReasonWorkers`-specific controller/token code only after equivalent generic coverage exists. Do not retain two competing production ownership models.

## 9. Required tests

### 9.1 Lease coordinator unit tests

Using a fake platform/engine and controllable grace duration, cover:

- multiple kinds and owners; independent close;
- duplicate close and concurrent close;
- run-to-worker and worker-to-run transitions with no release/reacquire gap;
- display flag recomputation and status callbacks;
- grace cancellation and stale timer callbacks;
- replacement with live run/tasks/worker leases;
- stale closes after replacement;
- new-generation acquisitions after old cleanup;
- immediate root shutdown and acquisition after shutdown;
- diagnostic counts, if exposed.

### 9.2 Direct pwr controller tests

Do not rely only on subagent fake controllers. Exercise the real pwr controller through session start/events/replacement/shutdown and prove:

- agent and task sources use the same lease coordinator;
- worker acquisition targets the current session;
- old engine holds are released on replacement;
- stale worker closes cannot affect the new session;
- pwr disabled and unsupported platforms remain fail-soft.

### 9.3 Handoff state-machine tests

Use fake clocks/senders/holds where practical:

- idle parent: launch → settle → dispose → debounce → send → parent start, with a continuous hold;
- parent already active: send closes the handoff without waiting for another start;
- reentrant parent start during send;
- grouped completions and independent lease ownership;
- stop/failure/paused immediate notices;
- no-notice and start-error paths;
- nil sender/send failure;
- fallback expiry and late parent start;
- replacement/shutdown with queued, sent, and pending notices;
- resume acquires before child restart;
- queued steer/follow-up turns do not release prematurely.

### 9.4 Real SDK-host regression

Retain or adapt the production fake-SDK-host test that launches an actual child through the extension wiring. Assert event order and hold continuity through child `session_shutdown`, disposal, notice send, and parent `agent_start`.

The regression must fail against the pre-refactor queue-only handoff when explicit parent-start ownership is removed, and the original parent-hold test must still fail against the pre-worker-hold baseline through a behavioral seam rather than only a compile failure.

### 9.5 Validation gates

Run, with inherited `PIG_SUBAGENT*` provenance variables unset where needed:

- focused new tests;
- `go test -race` for `pwr/...`, `subagents`, `link`, `permissions`, `provenance`, and `whoami`;
- full `go test ./...` and `go vet ./...` for the Go module;
- npm test/vet and package validation;
- formatting and `git diff --check`;
- any CI checks affected by changed files.

No test may depend on actual system sleep or elevated `powercfg` access.

## 10. Documentation

Update the pwr lifecycle comments and README to describe:

- generic activity leases;
- parent-owned async worker leases;
- explicit completion handoff and parent-start acknowledgment;
- grace as bounded fallback;
- replacement/shutdown semantics.

Keep this specification as the design record, including important ordering decisions and rejected alternatives.

## 11. Acceptance criteria

The refactor is acceptable only when:

- all invariants hold under the deterministic tests;
- no activity-specific production boolean/controller/token duplication remains;
- no worker lease is released solely because a completion was queued;
- parent-start handoff is the normal terminal path;
- old-generation cleanup cannot strand or drop a new engine hold;
- public notification formatting and async management behavior are unchanged;
- full tests, race tests, vet, formatting, package validation, and CI-relevant checks pass;
- the parent reviewer finds no remaining correctness or lifecycle issue.

## 12. Deliberately rejected alternatives

- **Add another reason per future feature:** repeats the current coupling and is the motivation for this refactor.
- **Only delay child pwr shutdown:** depends on the child loading pwr and substitutes a timeout for parent ownership.
- **Remove completion batching:** addresses a symptom rather than ownership and changes intended behavior.
- **Release after queueing:** leaves the handoff dependent on grace rather than explicit parent takeover.
- **A single global lease registry:** violates gh-839 session isolation and stale-generation safety.
- **A wholesale rewrite of pwr platform mechanics or the subagent fleet:** unnecessary risk; the engine and fleet are not the architectural problem.

## 13. Implementation notes (working tree)

- `pwr/internal/awake` now owns `Coordinator` (generation-scoped live lease map, counts, combined hold/display, grace timer generation) and removes the activity-specific `Reasons` booleans. `pwr.Controller` implements the public `ActivityController`/`Lease` boundary; its `Acquire` treats the `display` argument as a request and applies the current session's `pig-pwr.display` and `enabled` settings, while the coordinator computes the effective display flag as the OR of live lease flags.
- The pwr lifecycle handlers delegate to `runtime` methods (`startSession`, `agentStart`, `agentSettled`, `stopSession`) so the direct controller tests exercise the real controller/coordinator through session start, events, replacement and shutdown with a fake platform. Replacement serializes detach → old coordinator close → new coordinator construct → publish under the controller lock.
- `subagents` depends on a small local `ActivityController`/`ActivityLease` interface; the root `kcode-agent` factory adapts `pwr.Controller` to it without an import cycle. `Register` stays as a compatibility wrapper for both packages.
- Subagent handoffs use explicit phases (`running`, `settled`, `notice_queued`, `notice_sent`, `closed`) with close reasons (`parent_started`, `parent_active`, `no_notice`, `notice_failed`, `fallback`, `generation_closed`). A notice is registered as pending before `sendMessage`; queued notices remain owned by the debounce batch and are not closed merely by an unrelated parent start, while sent notices close on parent `agent_start`, immediately after a successful send when the parent is already active, or through failure/cleanup.
- The handoff fallback is one instance-local bounded timer per sent completion (30 seconds, matching pwr's release grace), scheduled through a per-runtime scheduler seam for deterministic tests. When it fires it closes the worker lease; pwr's ordinary grace then applies as for any last-lease release. This replaces relying on pwr's grace alone to bridge a queue-only release.
- Notice delivery is decoupled from child disposal: `notifyTurnEnd` queues/sends the completion notice first and starts the existing bounded, generation-safe `startDispose` path without waiting, so a wedged child `session_shutdown` cannot delay delivery. The disposal timeout and content are unchanged.
- Test isolation follows gh-839: new handoff tests install their child runner and completion batch window on their own `subagentRuntime`/`completionNotifier` instance rather than mutating the legacy package-global `runChild` or completion timing variables. `runStep` selects the owning runtime's runner override before falling back to the legacy global seam, preserving existing legacy tests and production behavior. No new test mutates shared package timing/timeout vars.
- Regression evidence: against baseline `230b022` a behavioral queue-only test (baseline's `NewTestExtensionWithWake` host wiring) failed because the worker lease released before parent `agent_start`; against baseline `751a3ec` (pre-worker-hold) a root-extension host status test failed because the parent `pig-pwr` status was never held while an async child ran, while the same behavioral test passed on `230b022` and on this working tree. The new host test encodes the pwr-before-subagents registration order so the parent run lease is acquired before worker handoffs close.
