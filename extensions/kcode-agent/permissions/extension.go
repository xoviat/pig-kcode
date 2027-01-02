package permissions

// The permission model's wiring: at session start this session's link endpoint
// is acquired — reference-counted with the subagents part for the same logical
// session (link/) — and the events the shell drives are bound to it; session
// shutdown releases this part's reference. Everything the two halves of this
// Package trade over the link is routed through the owning session endpoint,
// never a process-global registry, so two logical sessions sharing a PiG cell
// process stay isolated.

import (
	"fmt"
	"os"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
	"github.com/xoviat/pig-kcode/provenance"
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

// permissionSession is one extension instance's session-local routing and policy
// state: the link endpoint, the immediate parent session id read from session
// provenance (or the legacy RPC env), subscriptions, override and inherited
// policy. Nothing here is shared between extension instances.
type permissionSession struct {
	mu        sync.Mutex
	sessionID string
	parent    string
	linkSess  *link.Session
	sub       *link.PolicySubscription
	offs      []func()

	policyMu       sync.Mutex
	overrideMode   *Mode
	inherited      *mirroredPolicy
	policyRevision uint64
	generation     uint64
}

func (s *permissionSession) currentGeneration() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generation
}

func (s *permissionSession) validGeneration(g uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generation == g
}

func (s *permissionSession) setParent(parent string) {
	s.mu.Lock()
	s.parent = parent
	s.mu.Unlock()
}

func (s *permissionSession) parentID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parent
}

func (s *permissionSession) isChild() bool { return s.parentID() != "" }

func (s *permissionSession) validGenerationMessage(gen uint64) error {
	if !s.validGeneration(gen) {
		return errPermissionSessionReplaced
	}
	return nil
}

// emitFor emits only while gen is still current. Capturing the endpoint under
// the same lock check ensures a delayed old operation cannot emit through a
// replacement session's endpoint.
func (s *permissionSession) emitFor(gen uint64, channel string, data any) error {
	s.mu.Lock()
	if s.generation != gen {
		s.mu.Unlock()
		return errPermissionSessionReplaced
	}
	ep := s.linkSess
	s.mu.Unlock()
	if ep != nil {
		return ep.Emit(channel, data)
	}
	if s.isLegacy() {
		return link.Emit(channel, data)
	}
	return fmt.Errorf("the link is not listening")
}

func (s *permissionSession) broadcastFor(gen uint64, channel string, data any) error {
	s.mu.Lock()
	if s.generation != gen {
		s.mu.Unlock()
		return errPermissionSessionReplaced
	}
	ep := s.linkSess
	s.mu.Unlock()
	if ep != nil {
		return ep.BroadcastToChildSubscribers(channel, data)
	}
	if s.isLegacy() {
		return link.BroadcastToChildSubscribers(channel, data)
	}
	return fmt.Errorf("the link is not listening")
}

func (s *permissionSession) endpoint() *link.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.linkSess
}

func (s *permissionSession) isLegacy() bool { return s == legacyPolicySession }

func (s *permissionSession) emit(channel string, data any) error {
	if ep := s.endpoint(); ep != nil {
		return ep.Emit(channel, data)
	}
	if s.isLegacy() {
		return link.Emit(channel, data)
	}
	return fmt.Errorf("the link is not listening")
}

func (s *permissionSession) broadcast(channel string, data any) error {
	if ep := s.endpoint(); ep != nil {
		return ep.BroadcastToChildSubscribers(channel, data)
	}
	if s.isLegacy() {
		return link.BroadcastToChildSubscribers(channel, data)
	}
	return fmt.Errorf("the link is not listening")
}

func (s *permissionSession) on(channel string, fn func(any)) func() {
	if ep := s.endpoint(); ep != nil {
		return ep.On(channel, fn)
	}
	if s.isLegacy() {
		return link.On(channel, fn)
	}
	return func() {}
}

func (s *permissionSession) onOperation(op string, fn link.OperationHandler) func() {
	if ep := s.endpoint(); ep != nil {
		return ep.OnOperation(op, fn)
	}
	if s.isLegacy() {
		return link.OnOperation(op, fn)
	}
	return func() {}
}

// beginSession re-arms this extension instance for a new logical session: it
// releases the prior generation's handlers, parent subscription, link
// reference and policy state before binding the new link endpoint.
func (s *permissionSession) beginSession(ep *link.Session) {
	newID := ""
	if ep != nil {
		newID = ep.ID()
	}
	s.mu.Lock()
	sameSession := newID != "" && newID == s.sessionID
	oldOffs := s.offs
	oldSub := s.sub
	oldLink := s.linkSess
	s.sessionID = newID
	s.offs, s.sub, s.linkSess, s.parent = nil, nil, ep, ""
	s.generation++
	s.mu.Unlock()
	for _, off := range oldOffs {
		off()
	}
	if oldSub != nil {
		oldSub.Close()
	}
	s.resetPolicyForTransition(sameSession)
	if oldLink != nil {
		oldLink.Stop()
	}
}

// endSession releases this session's subscriptions, policy override/mirror and
// one reference to its link endpoint.
func (s *permissionSession) endSession() {
	s.mu.Lock()
	offs := s.offs
	sub := s.sub
	ep := s.linkSess
	s.offs, s.sub, s.linkSess, s.parent = nil, nil, nil, ""
	s.generation++
	s.mu.Unlock()
	for _, off := range offs {
		off()
	}
	if sub != nil {
		sub.Close()
	}
	// Keep the override/revision until we know whether the next session_start
	// is the same logical session (reload preserves it) or a different one
	// (beginSession resets it). Only the mirrored parent policy is dropped now.
	s.resetPolicyForTransition(true)
	if ep != nil {
		ep.Stop()
	}
}

// Register wires the permission model onto e: session start acquires the link
// endpoint for this logical session and binds its handlers; session shutdown
// releases them.
func Register(e *sdk.Extension) {
	sess := &permissionSession{}
	e.OnEvent(sdk.EventSessionStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		sid := ""
		if v, err := ctx.SessionManager().GetSessionID(); err == nil && v != "" {
			sid = v
		}
		var ep *link.Session
		if sid != "" {
			if l, err := link.StartSession(sid); err == nil {
				ep = l
			}
		}
		sess.beginSession(ep)
		// SDK children carry provenance in their session log; legacy RPC children in
		// PIG_PARENT_SESSION. No per-child environment mutation is needed for SDK children.
		prov := provenance.ReadOrEnv(ctx)
		sess.setParent(prov.ParentSessionID)
		bindLink(ctx, sess)
		gen := sess.currentGeneration()
		if parent := sess.parentID(); parent != "" && sid != "" {
			// A delegated child mirrors the parent agent's policy from startup
			// and follows every later update over the persistent subscription.
			refreshFromParent(ctx, sess, parent, sid, "session-start", gen)
		} else {
			sess.publishModeFor(ctx, gen, "session-start")
		}
		return nil, nil
	})
	e.OnEvent(sdk.EventSessionShutdown, func(ctx sdk.Context, _ map[string]any) (any, error) {
		sess.endSession()
		return nil, nil
	})
}

// publishMode hands the shell this agent's authoritative mode. With the shell not yet connected the emit fails and
// the shell's own request (or its next one) picks the mode up instead — the same "one of the two paths lands" the
// bus had.
func (s *permissionSession) publishMode(ctx sdk.Context, cause string) {
	payload := policyWire(s.effectivePolicy(ctx))
	payload["cause"] = cause
	if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
		payload["session"] = sid
	}
	_ = s.emit(modeChannel, payload)
}

func (s *permissionSession) publishModeFor(ctx sdk.Context, gen uint64, cause string) {
	if !s.validGeneration(gen) {
		return
	}
	payload := policyWire(s.effectivePolicy(ctx))
	payload["cause"] = cause
	if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
		payload["session"] = sid
	}
	_ = s.emitFor(gen, modeChannel, payload)
}

func publishMode(ctx sdk.Context, cause string) { legacyPolicySession.publishMode(ctx, cause) }

// refreshFromParent opens (or replaces) the parent policy subscription and
// fetches one snapshot. Called at child session_start and on an explicit shell
// mode request/reconnect — never on a timer.
func refreshFromParent(ctx sdk.Context, sess *permissionSession, parent, own, cause string, gen uint64) {
	if !sess.validGeneration(gen) {
		return
	}
	if sub := ensureParentSub(sess, parent, own); sub != nil {
		sess.mu.Lock()
		if sess.generation != gen {
			sess.mu.Unlock()
			sub.Close()
			return
		}
		old := sess.sub
		sess.sub = sub
		sess.mu.Unlock()
		if old != nil {
			old.Close()
		}
	}
	if !sess.validGeneration(gen) {
		return
	}
	var updated Policy
	changed := false
	if data, err := link.RequestParent(parent, own, parentPolicyOperation, nil, parentPolicyTimeout); err == nil {
		if mode, revision, ok := parsePolicyWire(data); ok {
			var current bool
			updated, changed, current = sess.applyInheritedFor(gen, parent, mode, revision)
			if !current {
				return
			}
		}
	}
	if !sess.validGeneration(gen) {
		return
	}
	sess.publishModeFor(ctx, gen, cause)
	if changed {
		sess.broadcastPolicyUpdateFor(gen, updated)
	}
}

// ensureParentSub opens one persistent policy subscription to the parent agent
// on this session's endpoint.
func ensureParentSub(sess *permissionSession, parent, own string) *link.PolicySubscription {
	var sub *link.PolicySubscription
	var err error
	if ep := sess.endpoint(); ep != nil {
		sub, err = ep.SubscribeParentPolicy(parent, own)
	} else if sess.isLegacy() {
		sub, err = link.SubscribeParentPolicy(parent, own)
	} else {
		return nil
	}
	if err != nil {
		return nil
	}
	return sub
}

// broadcastPolicyUpdate pushes a snapshot to every direct child agent
// subscribed on this session's link. Each child rebroadcasts to its own
// children, so the whole descendant tree follows one change.
func (s *permissionSession) broadcastPolicyUpdate(p Policy) {
	_ = s.broadcast(parentPolicyUpdateChannel, policyWire(p))
}

func (s *permissionSession) broadcastPolicyUpdateFor(gen uint64, p Policy) {
	_ = s.broadcastFor(gen, parentPolicyUpdateChannel, policyWire(p))
}

func handleParentPolicyUpdate(ctx sdk.Context, sess *permissionSession, data any, gen uint64) {
	if !sess.validGeneration(gen) {
		return
	}
	parent := sess.parentID()
	if parent == "" {
		return
	}
	mode, revision, ok := parsePolicyWire(data)
	if !ok {
		return
	}
	p, changed, current := sess.applyInheritedFor(gen, parent, mode, revision)
	if !current || !changed {
		return
	}
	if !sess.validGeneration(gen) {
		return
	}
	sess.publishModeFor(ctx, gen, "parent-update")
	sess.broadcastPolicyUpdateFor(gen, p)
}

func handleSet(ctx sdk.Context, sess *permissionSession, data any, gen uint64) {
	if !sess.validGeneration(gen) {
		return
	}
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	go func() {
		if !sess.validGeneration(gen) {
			return
		}
		answer := map[string]any{"id": id}
		mode, source, revision, err := sess.setPolicyFor(ctx, raw["mode"], gen)
		if err == errPermissionSessionReplaced {
			return
		}
		if err != nil {
			answer["ok"] = false
			answer["error"] = err.Error()
		} else {
			answer["ok"] = true
			answer["mode"] = string(mode)
			answer["source"] = source
			answer["revision"] = revision
		}
		_ = sess.emitFor(gen, setAnswerChannel, answer)
	}()
}

func (s *permissionSession) setPolicyFor(ctx sdk.Context, rawMode any, gen uint64) (Mode, string, uint64, error) {
	s.mu.Lock()
	if s.generation != gen {
		s.mu.Unlock()
		return "", "", 0, errPermissionSessionReplaced
	}
	isChild := s.parent != ""
	s.mu.Unlock()
	if isChild {
		return "", "", 0, fmt.Errorf("permission mode is inherited from the parent session and cannot be changed in a child")
	}
	value, _ := rawMode.(string)
	mode, ok := parseMode(value)
	if !ok {
		return "", "", 0, fmt.Errorf("unknown permission mode %q", value)
	}
	p, changed, current := s.setOverrideFor(gen, mode)
	if !current {
		return "", "", 0, errPermissionSessionReplaced
	}
	if changed {
		s.publishModeFor(ctx, gen, "set")
		s.broadcastPolicyUpdateFor(gen, p)
	}
	if !s.validGeneration(gen) {
		return "", "", 0, errPermissionSessionReplaced
	}
	return p.Mode, p.Source, p.Revision, nil
}

func (s *permissionSession) setPolicy(ctx sdk.Context, isChild bool, rawMode any) (Mode, string, uint64, error) {
	if isChild {
		return "", "", 0, fmt.Errorf("permission mode is inherited from the parent session and cannot be changed in a child")
	}
	value, _ := rawMode.(string)
	mode, ok := parseMode(value)
	if !ok {
		return "", "", 0, fmt.Errorf("unknown permission mode %q", value)
	}
	p, changed := s.setOverride(mode)
	if changed {
		s.publishMode(ctx, "set")
		s.broadcastPolicyUpdate(p)
	}
	return p.Mode, p.Source, p.Revision, nil
}

// setPolicy is the legacy package-level adapter (tests and legacy env path).
func setPolicy(ctx sdk.Context, rawMode any) (Mode, string, uint64, error) {
	return legacyPolicySession.setPolicy(ctx, os.Getenv("PIG_PARENT_SESSION") != "", rawMode)
}

func setPolicyChild(ctx sdk.Context, isChild bool, rawMode any) (Mode, string, uint64, error) {
	return legacyPolicySession.setPolicy(ctx, isChild, rawMode)
}

// bindLink binds the events the shell drives on this session's endpoint. A
// previous session's subscriptions are released first, so a reload never
// answers twice.
func bindLink(ctx sdk.Context, sess *permissionSession) {
	gen := sess.currentGeneration()
	var bound []func()
	bound = append(bound, sess.on(modeRequestChannel, func(any) {
		if !sess.validGeneration(gen) {
			return
		}
		if parent := sess.parentID(); parent != "" {
			if own, err := ctx.SessionManager().GetSessionID(); err == nil && own != "" {
				go refreshFromParent(ctx, sess, parent, own, "request", gen)
				return
			}
		}
		sess.publishModeFor(ctx, gen, "request")
	}))
	bound = append(bound, sess.on(setChannel, func(data any) {
		if !sess.validGeneration(gen) {
			return
		}
		handleSet(ctx, sess, data, gen)
	}))
	bound = append(bound, sess.on(parentPolicyUpdateChannel, func(data any) {
		if !sess.validGeneration(gen) {
			return
		}
		handleParentPolicyUpdate(ctx, sess, data, gen)
	}))
	bound = append(bound, sess.on(askChannel, func(data any) {
		if !sess.validGeneration(gen) {
			return
		}
		handleAsk(ctx, sess, data, gen)
	}))
	bound = append(bound, sess.onOperation(parentAskOperation, func(_ string, request map[string]any) (any, error) {
		if err := sess.validGenerationMessage(gen); err != nil {
			return nil, err
		}
		allow, reason := answerAskFor(ctx, sess, sess.parentID(), request)
		if err := sess.validGenerationMessage(gen); err != nil {
			return nil, err
		}
		return map[string]any{"allow": allow, "reason": reason}, nil
	}))
	bound = append(bound, sess.onOperation(parentPolicyOperation, func(_ string, _ map[string]any) (any, error) {
		if err := sess.validGenerationMessage(gen); err != nil {
			return nil, err
		}
		return policyWire(sess.effectivePolicy(ctx)), nil
	}))
	sess.mu.Lock()
	if sess.generation != gen {
		sess.mu.Unlock()
		for _, o := range bound {
			o()
		}
		return
	}
	old := sess.offs
	sess.offs = bound
	sess.mu.Unlock()
	for _, o := range old {
		o()
	}
}

// handleAsk answers the local shell off the link reader goroutine. A prompt
// may wait for a person; it must not stall status, mode, or control events.
func handleAsk(ctx sdk.Context, sess *permissionSession, data any, gen uint64) {
	if !sess.validGeneration(gen) {
		return
	}
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	go func() {
		if !sess.validGeneration(gen) {
			return
		}
		allow, reason := answerAskForGeneration(ctx, sess, sess.parentID(), raw, gen)
		if !sess.validGeneration(gen) || reason == errPermissionSessionReplaced.Error() {
			return
		}
		_ = sess.emitFor(gen, answerChannel, map[string]any{
			"id": id, "allow": allow, "reason": reason,
		})
	}()
}

func answerAskForGeneration(ctx sdk.Context, sess *permissionSession, parent string, raw map[string]any, gen uint64) (bool, string) {
	if requested, _ := raw["requested"].(string); requested != "" {
		allowed, current := sess.canAutoApproveFor(ctx, gen, requested, parent != "")
		if !current {
			return false, errPermissionSessionReplaced.Error()
		}
		if allowed {
			return true, ""
		}
		// The generation-fenced check already declined auto-approval; avoid
		// re-checking the mutable policy in answerAskFor.
		without := make(map[string]any, len(raw))
		for k, v := range raw {
			if k != "requested" {
				without[k] = v
			}
		}
		raw = without
	}
	return answerAskFor(ctx, sess, parent, raw)
}

// answerAsk routes every delegated child's prompt through the agent
// extension hierarchy. Only the root session displays the dialog; a missing
// parent, malformed response, or timeout denies and executes nothing.
func answerAsk(ctx sdk.Context, raw map[string]any) (bool, string) {
	parent := os.Getenv("PIG_PARENT_SESSION")
	return answerAskFor(ctx, legacyPolicySession, parent, raw)
}

func answerAskFor(ctx sdk.Context, sess *permissionSession, parent string, raw map[string]any) (bool, string) {
	if requested, _ := raw["requested"].(string); requested != "" && sess.canAutoApprove(ctx, requested, parent != "") {
		// The agent's authoritative policy already grants this mode (for
		// example the root is danger-full-access and a child's stale shell asks
		// to escalate to it): approve silently — no dialog, no timeout.
		return true, ""
	}
	if parent != "" {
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
