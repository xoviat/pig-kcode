package permissions

// The permission model's wiring: at session start this session's link server is up — idempotently, the subagents
// part starts the same server with the same session id (link/) — and the two events the shell drives are bound;
// session shutdown releases them. Everything the two halves of this Package used to trade over pi.events now rides
// the Package's persistent link: the mode, the escalation asks and their verdicts are events on one connection that
// is opened once and stays open.

import (
	"fmt"
	"os"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

// The four link event channels between the two extensions of this Package — the names the bus used, so the payloads
// and their handling are unchanged; only the transport moved.
const (
	// modeChannel (agent → shell): the configured mode, as it changes and
	// as the answer to a request.
	modeChannel = "agent:permission"
	// modeRequestChannel (shell → agent): "what is the mode now?" — the
	// answer rides modeChannel with cause "request".
	modeRequestChannel = "agent:permission.request"
	// askChannel (shell → agent): one escalation ask, carrying the dialog
	// title the shell built (byte-stable, so it reads like the shell's own
	// dialog would).
	askChannel = "agent:permission.ask"
	// answerChannel (agent → shell): the verdict for one ask.
	answerChannel = "agent:permission.answer"

	// setChannel (shell → agent): "/permissions <mode>" asks the agent to
	// change the root policy; setAnswerChannel (agent → shell) is the ack.
	setChannel       = "agent:permission.set"
	setAnswerChannel = "agent:permission.set.answer"

	// parentAskOperation carries a child's ask to its parent agent. A
	// delegated child forwards recursively until the root session's UI answers.
	parentAskOperation = "agent:permission.parent-ask"
	// parentAskTimeout leaves transport headroom between the root prompt's
	// 240-second cap and the shell's 300-second fail-closed deadline.
	parentAskTimeout = maxPromptTimeout + 10*time.Second

	// parentPolicyOperation fetches the parent agent's current policy.
	parentPolicyOperation = "agent:permission.policy"
	// parentPolicyUpdateChannel pushes a policy snapshot from a parent agent to
	// its subscribed child agents (link role "policy"). Children recursively
	// rebroadcast to their own subscribers.
	parentPolicyUpdateChannel = "agent:permission.policy-update"
	// parentPolicyTimeout bounds one startup/snapshot fetch.
	parentPolicyTimeout = 3 * time.Second
)

// The parent policy subscription is a single persistent event connection per
// child agent (no polling): the parent pushes snapshots on every policy change.
var (
	parentSubMu sync.Mutex
	parentSub   *link.PolicySubscription
)

// The link subscriptions this session bound, unsubscribed at session_shutdown.
var (
	offMu sync.Mutex
	offs  []func()
)

// Register wires the permission model onto e: session start brings the link up and binds the endpoints, session
// shutdown releases them.
func Register(e *sdk.Extension) {
	e.OnEvent(sdk.EventSessionStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		sid := ""
		if v, err := ctx.SessionManager().GetSessionID(); err == nil && v != "" {
			sid = v
			_ = link.Start(sid)
		}
		bindLink(ctx)
		if parent := os.Getenv("PIG_PARENT_SESSION"); parent != "" && sid != "" {
			// A delegated child mirrors the parent agent's policy from startup
			// and follows every later update over the persistent subscription.
			refreshFromParent(ctx, parent, sid, "session-start")
		} else {
			publishMode(ctx, "session-start")
		}
		return nil, nil
	})
	e.OnEvent(sdk.EventSessionShutdown, func(ctx sdk.Context, _ map[string]any) (any, error) {
		releaseLink()
		closeParentSub()
		clearInherited()
		link.Stop()
		return nil, nil
	})
}

// publishMode hands the shell this agent's authoritative mode. With the shell not yet connected the emit fails and
// the shell's own request (or its next one) picks the mode up instead — the same "one of the two paths lands" the
// bus had.
func publishMode(ctx sdk.Context, cause string) {
	payload := policyWire(effectivePolicy(ctx))
	payload["cause"] = cause
	if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
		payload["session"] = sid
	}
	_ = link.Emit(modeChannel, payload)
}

// refreshFromParent opens (or replaces) the parent policy subscription and
// fetches one snapshot. Called at child session_start and on an explicit shell
// mode request/reconnect — never on a timer.
func refreshFromParent(ctx sdk.Context, parent, own, cause string) {
	ensureParentSub(parent, own)
	var updated Policy
	changed := false
	if data, err := link.RequestParent(parent, own, parentPolicyOperation, nil, parentPolicyTimeout); err == nil {
		if mode, revision, ok := parsePolicyWire(data); ok {
			updated, changed = applyInherited(parent, mode, revision)
		}
	}
	publishMode(ctx, cause)
	if changed {
		broadcastPolicyUpdate(updated)
	}
}

// ensureParentSub keeps exactly one persistent policy subscription to the
// parent agent. A reconnect replaces the old connection (the parent closes it).
func ensureParentSub(parent, own string) {
	sub, err := link.SubscribeParentPolicy(parent, own)
	if err != nil {
		return
	}
	parentSubMu.Lock()
	old := parentSub
	parentSub = sub
	parentSubMu.Unlock()
	if old != nil {
		old.Close()
	}
}

func closeParentSub() {
	parentSubMu.Lock()
	sub := parentSub
	parentSub = nil
	parentSubMu.Unlock()
	if sub != nil {
		sub.Close()
	}
}

// broadcastPolicyUpdate pushes a snapshot to every direct child agent
// subscribed on this session's link. Each child rebroadcasts to its own
// children, so the whole descendant tree follows one change.
func broadcastPolicyUpdate(p Policy) {
	_ = link.BroadcastToChildSubscribers(parentPolicyUpdateChannel, policyWire(p))
}

func handleParentPolicyUpdate(ctx sdk.Context, data any) {
	parent := os.Getenv("PIG_PARENT_SESSION")
	if parent == "" {
		return
	}
	mode, revision, ok := parsePolicyWire(data)
	if !ok {
		return
	}
	p, changed := applyInherited(parent, mode, revision)
	if !changed {
		return
	}
	publishMode(ctx, "parent-update")
	broadcastPolicyUpdate(p)
}

func handleSet(ctx sdk.Context, data any) {
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	go func() {
		answer := map[string]any{"id": id}
		mode, source, revision, err := setPolicy(ctx, raw["mode"])
		if err != nil {
			answer["ok"] = false
			answer["error"] = err.Error()
		} else {
			answer["ok"] = true
			answer["mode"] = string(mode)
			answer["source"] = source
			answer["revision"] = revision
		}
		_ = link.Emit(setAnswerChannel, answer)
	}()
}

func setPolicy(ctx sdk.Context, rawMode any) (Mode, string, uint64, error) {
	if os.Getenv("PIG_PARENT_SESSION") != "" {
		return "", "", 0, fmt.Errorf("permission mode is inherited from the parent session and cannot be changed in a child")
	}
	value, _ := rawMode.(string)
	mode, ok := parseMode(value)
	if !ok {
		return "", "", 0, fmt.Errorf("unknown permission mode %q", value)
	}
	p, changed := setOverride(mode)
	if changed {
		publishMode(ctx, "set")
		broadcastPolicyUpdate(p)
	}
	return p.Mode, p.Source, p.Revision, nil
}

// bindLink binds the two events the shell drives. A previous session's subscriptions are released first, so a
// reload never answers twice.
func bindLink(ctx sdk.Context) {
	var bound []func()
	bound = append(bound, link.On(modeRequestChannel, func(any) {
		if parent := os.Getenv("PIG_PARENT_SESSION"); parent != "" {
			if own, err := ctx.SessionManager().GetSessionID(); err == nil && own != "" {
				go refreshFromParent(ctx, parent, own, "request")
				return
			}
		}
		publishMode(ctx, "request")
	}))
	bound = append(bound, link.On(setChannel, func(data any) {
		handleSet(ctx, data)
	}))
	bound = append(bound, link.On(parentPolicyUpdateChannel, func(data any) {
		handleParentPolicyUpdate(ctx, data)
	}))
	bound = append(bound, link.On(askChannel, func(data any) {
		handleAsk(ctx, data)
	}))
	bound = append(bound, link.OnOperation(parentAskOperation, func(_ string, request map[string]any) (any, error) {
		allow, reason := answerAsk(ctx, request)
		return map[string]any{"allow": allow, "reason": reason}, nil
	}))
	bound = append(bound, link.OnOperation(parentPolicyOperation, func(_ string, _ map[string]any) (any, error) {
		return policyWire(effectivePolicy(ctx)), nil
	}))
	offMu.Lock()
	old := offs
	offs = bound
	offMu.Unlock()
	for _, o := range old {
		o()
	}
}

// releaseLink unsubscribes both endpoints.
func releaseLink() {
	offMu.Lock()
	old := offs
	offs = nil
	offMu.Unlock()
	for _, o := range old {
		o()
	}
}

// handleAsk answers the local shell off the link reader goroutine. A prompt
// may wait for a person; it must not stall status, mode, or control events.
func handleAsk(ctx sdk.Context, data any) {
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	go func() {
		allow, reason := answerAsk(ctx, raw)
		_ = link.Emit(answerChannel, map[string]any{
			"id": id, "allow": allow, "reason": reason,
		})
	}()
}

// answerAsk routes every delegated child's prompt through the agent
// extension hierarchy. Only the root session displays the dialog; a missing
// parent, malformed response, or timeout denies and executes nothing.
func answerAsk(ctx sdk.Context, raw map[string]any) (bool, string) {
	if requested, _ := raw["requested"].(string); requested != "" && canAutoApprove(ctx, requested) {
		// The agent's authoritative policy already grants this mode (for
		// example the root is danger-full-access and a child's stale shell asks
		// to escalate to it): approve silently — no dialog, no timeout.
		return true, ""
	}
	if parent := os.Getenv("PIG_PARENT_SESSION"); parent != "" {
		own, err := ctx.SessionManager().GetSessionID()
		if err != nil || own == "" {
			return false, "the child has no session id for parent permission routing"
		}
		return forwardPermissionAsk(parent, own, raw)
	}
	title, _ := raw["title"].(string)
	if title == "" {
		summary, _ := raw["summary"].(string)
		title = "Sandbox escalation: allow this command?\n\n" + summary
	}
	return permissionPrompt(ctx, title)
}

func forwardPermissionAsk(parent, own string, raw map[string]any) (bool, string) {
	data, err := link.RequestParent(parent, own, parentAskOperation, raw, parentAskTimeout)
	if err != nil {
		return false, fmt.Sprintf("parent permission prompt failed: %v", err)
	}
	answer, _ := data.(map[string]any)
	allow, ok := answer["allow"].(bool)
	if !ok {
		return false, "parent permission prompt returned a malformed verdict"
	}
	reason, _ := answer["reason"].(string)
	return allow, reason
}
