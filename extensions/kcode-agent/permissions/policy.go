package permissions

// The policy state owned by this agent extension: a root session's
// `/permissions` override or the policy mirrored from the parent agent in a
// delegated child. It lives on the extension instance's permissionSession so
// two logical sessions sharing a PiG cell process never see each other's
// policy. The shell never holds an override of its own: it only displays and
// enforces the policy this agent publishes over the link.

import (
	"errors"
	"os"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// Policy is one snapshot published to the shell and to child agents.
type Policy struct {
	Mode     Mode
	Source   string // "override" | "parent" | "config"
	Revision uint64
}

// errPermissionSessionReplaced marks an async permission operation whose
// session generation was replaced before it could apply or emit a result.
var errPermissionSessionReplaced = errors.New("the permission session was replaced")

type mirroredPolicy struct {
	parent   string
	mode     Mode
	revision uint64
}

// parseMode parses one of the three mode names. Unknown names are rejected;
// callers that read untrusted config keep their own fail-safe fallback.
func parseMode(raw string) (Mode, bool) {
	switch Mode(strings.TrimSpace(raw)) {
	case ModeReadonly:
		return ModeReadonly, true
	case ModeWorkspaceWrite:
		return ModeWorkspaceWrite, true
	case ModeDangerFullAccess:
		return ModeDangerFullAccess, true
	default:
		return "", false
	}
}

// modeRank orders the modes for "is already at least this permissive?" checks.
func modeRank(m Mode) int {
	switch m {
	case ModeReadonly:
		return 0
	case ModeWorkspaceWrite:
		return 1
	case ModeDangerFullAccess:
		return 2
	default:
		return -1
	}
}

// effectivePolicy is this session's authoritative policy. A delegated child
// mirrors its parent's policy once that policy has arrived; a root agent
// layers its `/permissions` override over the sandbox.json default.
func (s *permissionSession) effectivePolicy(ctx sdk.Context) Policy {
	s.policyMu.Lock()
	if s.inherited != nil {
		p := Policy{Mode: s.inherited.mode, Source: "parent", Revision: s.inherited.revision}
		s.policyMu.Unlock()
		return p
	}
	if s.overrideMode != nil {
		p := Policy{Mode: *s.overrideMode, Source: "override", Revision: s.policyRevision}
		s.policyMu.Unlock()
		return p
	}
	rev := s.policyRevision
	s.policyMu.Unlock()
	return Policy{Mode: loadMode(ctx), Source: "config", Revision: rev}
}

// setOverride installs this session's `/permissions` mode. It returns the new
// snapshot and whether anything changed (the source flips to override even when
// the value equals the config default).
func (s *permissionSession) setOverride(mode Mode) (Policy, bool) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	return s.setOverrideLocked(mode)
}

func (s *permissionSession) setOverrideLocked(mode Mode) (Policy, bool) {
	changed := s.overrideMode == nil || *s.overrideMode != mode
	if changed {
		m := mode
		s.overrideMode = &m
		s.policyRevision++
	}
	return Policy{Mode: mode, Source: "override", Revision: s.policyRevision}, changed
}

// setOverrideFor applies an override only when gen is still the current
// session generation, atomically with respect to beginSession/endSession.
func (s *permissionSession) setOverrideFor(gen uint64, mode Mode) (Policy, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.generation != gen {
		return Policy{}, false, false
	}
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	p, changed := s.setOverrideLocked(mode)
	return p, changed, true
}

// applyInherited replaces this child's mirrored policy when the update is not
// older than what it already has. Revision ordering closes the race between
// the initial fetch and a subscription update arriving first.
func (s *permissionSession) applyInherited(parent string, mode Mode, revision uint64) (Policy, bool) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	return s.applyInheritedLocked(parent, mode, revision)
}

func (s *permissionSession) applyInheritedLocked(parent string, mode Mode, revision uint64) (Policy, bool) {
	if s.inherited != nil && revision < s.inherited.revision {
		p := Policy{Mode: s.inherited.mode, Source: "parent", Revision: s.inherited.revision}
		return p, false
	}
	if s.inherited != nil && revision == s.inherited.revision && s.inherited.mode == mode {
		p := Policy{Mode: s.inherited.mode, Source: "parent", Revision: s.inherited.revision}
		return p, false
	}
	s.inherited = &mirroredPolicy{parent: parent, mode: mode, revision: revision}
	return Policy{Mode: mode, Source: "parent", Revision: revision}, true
}

// applyInheritedFor applies a parent policy snapshot only when gen is still
// the current session generation; a delayed fetch from a replaced session
// cannot overwrite the new session's policy.
func (s *permissionSession) applyInheritedFor(gen uint64, parent string, mode Mode, revision uint64) (Policy, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.generation != gen {
		return Policy{}, false, false
	}
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	p, changed := s.applyInheritedLocked(parent, mode, revision)
	return p, changed, true
}

func (s *permissionSession) clearInherited() {
	s.policyMu.Lock()
	s.inherited = nil
	s.policyMu.Unlock()
}

func (s *permissionSession) resetPolicy() {
	s.policyMu.Lock()
	s.overrideMode = nil
	s.inherited = nil
	s.policyRevision = 0
	s.policyMu.Unlock()
}

// resetPolicyForTransition clears the mirrored parent policy always; a reload
// of the same logical session preserves its own /permissions override (the
// prior behaviour), while a genuinely different session starts clean.
func (s *permissionSession) resetPolicyForTransition(preserveOverride bool) {
	s.policyMu.Lock()
	s.inherited = nil
	if !preserveOverride {
		s.overrideMode = nil
		s.policyRevision = 0
	}
	s.policyMu.Unlock()
}

// policyWire is the JSON shape sent to the shell (modeChannel) and to child
// policy subscribers (policyUpdateChannel).
func policyWire(p Policy) map[string]any {
	return map[string]any{
		"mode":     string(p.Mode),
		"source":   p.Source,
		"revision": p.Revision,
	}
}

// parsePolicyWire reads a mode/revision snapshot received over the link.
// A missing revision is treated as 0; mode/revision must both be valid.
func parsePolicyWire(data any) (mode Mode, revision uint64, ok bool) {
	raw, isMap := data.(map[string]any)
	if !isMap {
		return "", 0, false
	}
	modeStr, _ := raw["mode"].(string)
	m, good := parseMode(modeStr)
	if !good {
		return "", 0, false
	}
	switch v := raw["revision"].(type) {
	case float64:
		if v > 0 {
			revision = uint64(v)
		}
	case int:
		if v > 0 {
			revision = uint64(v)
		}
	case int64:
		if v > 0 {
			revision = uint64(v)
		}
	case uint64:
		revision = v
	}
	return m, revision, true
}

// canAutoApprove reports whether this session's authoritative policy already
// grants the requested escalation mode. A delegated child only uses its
// mirrored parent policy (never an unconfirmed config fallback), so an
// unreachable parent still routes the ask upward instead of approving wider
// than the root allows.
func (s *permissionSession) canAutoApproveFor(ctx sdk.Context, gen uint64, requested string, isChild bool) (bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.generation != gen {
		return false, false
	}
	return s.canAutoApprove(ctx, requested, isChild), true
}

func (s *permissionSession) canAutoApprove(ctx sdk.Context, requested string, isChild bool) bool {
	req, ok := parseMode(requested)
	if !ok {
		return false
	}
	s.policyMu.Lock()
	mirrored := s.inherited != nil
	var current Mode
	hasOverride := s.overrideMode != nil
	if mirrored {
		current = s.inherited.mode
	} else if hasOverride {
		current = *s.overrideMode
	}
	s.policyMu.Unlock()
	if isChild && !mirrored {
		return false
	}
	if !mirrored && !hasOverride {
		current = loadMode(ctx)
	}
	return modeRank(req) <= modeRank(current)
}

// Legacy package-level policy session: tests and the legacy RPC environment
// path use it; production extension handlers always use their own
// permissionSession.
var legacyPolicySession = &permissionSession{}

func effectivePolicy(ctx sdk.Context) Policy { return legacyPolicySession.effectivePolicy(ctx) }
func setOverride(mode Mode) (Policy, bool)   { return legacyPolicySession.setOverride(mode) }
func applyInherited(parent string, mode Mode, revision uint64) (Policy, bool) {
	return legacyPolicySession.applyInherited(parent, mode, revision)
}
func clearInherited()          { legacyPolicySession.clearInherited() }
func resetPolicyStateForTest() { legacyPolicySession.resetPolicy() }
func canAutoApprove(ctx sdk.Context, requested string) bool {
	return legacyPolicySession.canAutoApprove(ctx, requested, os.Getenv("PIG_PARENT_SESSION") != "")
}
func canAutoApproveChild(ctx sdk.Context, requested string, isChild bool) bool {
	return legacyPolicySession.canAutoApprove(ctx, requested, isChild)
}
