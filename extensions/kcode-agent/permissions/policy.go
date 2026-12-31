package permissions

// The policy state owned by this agent extension: a root session's
// `/permissions` override (process-wide, like the shell's old override) or
// the policy mirrored from the parent agent in a delegated child. The shell
// never holds an override of its own: it only displays and enforces the
// policy this agent publishes over the link.

import (
	"os"
	"strings"
	"sync"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// Policy is one snapshot published to the shell and to child agents.
type Policy struct {
	Mode     Mode
	Source   string // "override" | "parent" | "config"
	Revision uint64
}

type mirroredPolicy struct {
	parent   string
	mode     Mode
	revision uint64
}

var (
	policyMu       sync.Mutex
	overrideMode   *Mode
	inherited      *mirroredPolicy
	policyRevision uint64
)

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

// effectivePolicy is this agent's authoritative policy. A delegated child
// mirrors its parent's policy once that policy has arrived; a root agent
// layers its `/permissions` override over the sandbox.json default.
func effectivePolicy(ctx sdk.Context) Policy {
	policyMu.Lock()
	if inherited != nil {
		p := Policy{Mode: inherited.mode, Source: "parent", Revision: inherited.revision}
		policyMu.Unlock()
		return p
	}
	if overrideMode != nil {
		p := Policy{Mode: *overrideMode, Source: "override", Revision: policyRevision}
		policyMu.Unlock()
		return p
	}
	rev := policyRevision
	policyMu.Unlock()
	return Policy{Mode: loadMode(ctx), Source: "config", Revision: rev}
}

// setOverride installs the root session's /permissions mode. It returns the
// new snapshot and whether anything changed (the source flips to override
// even when the value equals the config default).
func setOverride(mode Mode) (Policy, bool) {
	policyMu.Lock()
	defer policyMu.Unlock()
	changed := overrideMode == nil || *overrideMode != mode
	if changed {
		m := mode
		overrideMode = &m
		policyRevision++
	}
	return Policy{Mode: mode, Source: "override", Revision: policyRevision}, changed
}

// applyInherited replaces this child's mirrored policy when the update is
// not older than what it already has. Revision ordering closes the race
// between the initial fetch and a subscription update arriving first.
func applyInherited(parent string, mode Mode, revision uint64) (Policy, bool) {
	policyMu.Lock()
	defer policyMu.Unlock()
	if inherited != nil && revision < inherited.revision {
		p := Policy{Mode: inherited.mode, Source: "parent", Revision: inherited.revision}
		return p, false
	}
	if inherited != nil && revision == inherited.revision && inherited.mode == mode {
		p := Policy{Mode: inherited.mode, Source: "parent", Revision: inherited.revision}
		return p, false
	}
	inherited = &mirroredPolicy{parent: parent, mode: mode, revision: revision}
	return Policy{Mode: mode, Source: "parent", Revision: revision}, true
}

func clearInherited() {
	policyMu.Lock()
	inherited = nil
	policyMu.Unlock()
}

// resetPolicyStateForTest clears the process-global policy state between
// tests without touching the production lifecycle.
func resetPolicyStateForTest() {
	policyMu.Lock()
	overrideMode = nil
	inherited = nil
	policyRevision = 0
	policyMu.Unlock()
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

// canAutoApprove reports whether this agent's authoritative policy already
// grants the requested escalation mode. A delegated child only uses its
// mirrored parent policy (never an unconfirmed config fallback), so an
// unreachable parent still routes the ask upward instead of approving wider
// than the root allows.
func canAutoApprove(ctx sdk.Context, requested string) bool {
	req, ok := parseMode(requested)
	if !ok {
		return false
	}
	isChild := os.Getenv("PIG_PARENT_SESSION") != ""
	policyMu.Lock()
	mirrored := inherited != nil
	var current Mode
	hasOverride := overrideMode != nil
	if mirrored {
		current = inherited.mode
	} else if hasOverride {
		current = *overrideMode
	}
	policyMu.Unlock()
	if isChild && !mirrored {
		// The child has not confirmed its parent's policy yet: let the
		// parent agent decide rather than approving against a local default.
		return false
	}
	if !mirrored && !hasOverride {
		// Root without an override: the configured mode is authoritative.
		current = loadMode(ctx)
	}
	return modeRank(req) <= modeRank(current)
}
