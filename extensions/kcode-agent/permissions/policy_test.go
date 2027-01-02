package permissions

import (
	"os"
	"path/filepath"
	"testing"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

func withSandboxConfig(t *testing.T, body string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	if body != "" {
		path := filepath.Join(home, "agent", "sandbox.json")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	resetPolicyStateForTest()
	t.Cleanup(resetPolicyStateForTest)
}

func TestOverrideBeatsConfigAndIncrementsRevision(t *testing.T) {
	withSandboxConfig(t, `{"mode":"workspace-write"}`)
	ctx := sdk.Context{}
	if got := effectivePolicy(ctx); got.Mode != ModeWorkspaceWrite || got.Source != "config" {
		t.Fatalf("initial policy = %+v", got)
	}
	p, changed := setOverride(ModeDangerFullAccess)
	if !changed || p.Mode != ModeDangerFullAccess || p.Source != "override" || p.Revision != 1 {
		t.Fatalf("set override = (%+v, %v)", p, changed)
	}
	if got := effectivePolicy(ctx); got != p {
		t.Fatalf("effective policy = %+v, want %+v", got, p)
	}
	// Setting the same mode does not bump the revision.
	same, changed := setOverride(ModeDangerFullAccess)
	if changed || same.Revision != 1 {
		t.Fatalf("same-mode set = (%+v, %v)", same, changed)
	}
}

func TestInheritedPolicyIgnoresStaleRevision(t *testing.T) {
	withSandboxConfig(t, "")
	first, changed := applyInherited("parent", ModeWorkspaceWrite, 2)
	if !changed || first.Source != "parent" || first.Mode != ModeWorkspaceWrite {
		t.Fatalf("first mirror = (%+v, %v)", first, changed)
	}
	stale, changed := applyInherited("parent", ModeReadonly, 1)
	if changed || stale.Mode != ModeWorkspaceWrite || stale.Revision != 2 {
		t.Fatalf("stale update applied: (%+v, %v)", stale, changed)
	}
	newer, changed := applyInherited("parent", ModeDangerFullAccess, 3)
	if !changed || newer.Mode != ModeDangerFullAccess || newer.Revision != 3 {
		t.Fatalf("newer update ignored: (%+v, %v)", newer, changed)
	}
	// A child's effective policy is the mirrored one, not its config default.
	if got := effectivePolicy(sdk.Context{}); got.Mode != ModeDangerFullAccess || got.Source != "parent" {
		t.Fatalf("child effective policy = %+v", got)
	}
}

func TestChildSetIsRefused(t *testing.T) {
	withSandboxConfig(t, "")
	t.Setenv("PIG_PARENT_SESSION", "parent-session")
	if _, _, _, err := setPolicy(sdk.Context{}, "danger-full-access"); err == nil {
		t.Fatal("child permission set was accepted")
	}
}

func TestAutoApprovalUsesAuthoritativePolicy(t *testing.T) {
	withSandboxConfig(t, `{"mode":"workspace-write"}`)
	ctx := sdk.Context{}
	if canAutoApprove(ctx, string(ModeDangerFullAccess)) {
		t.Fatal("workspace-write auto-approved danger-full-access")
	}
	if !canAutoApprove(ctx, string(ModeWorkspaceWrite)) {
		t.Fatal("workspace-write did not auto-approve workspace-write")
	}
	setOverride(ModeDangerFullAccess)
	if !canAutoApprove(ctx, string(ModeDangerFullAccess)) {
		t.Fatal("danger-full-access did not auto-approve danger-full-access")
	}
	if canAutoApprove(ctx, "bogus") {
		t.Fatal("unknown requested mode was auto-approved")
	}

	// A child with a confirmed mirrored parent policy can approve what that
	// policy already grants.
	resetPolicyStateForTest()
	t.Setenv("PIG_PARENT_SESSION", "parent-session")
	if canAutoApprove(ctx, string(ModeDangerFullAccess)) {
		t.Fatal("child without a mirror auto-approved against its fallback")
	}
	applyInherited("parent-session", ModeDangerFullAccess, 4)
	if !canAutoApprove(ctx, string(ModeDangerFullAccess)) {
		t.Fatal("child with a danger-full-access mirror did not auto-approve")
	}
}

func TestAnswerAskAutoApprovesWithoutPrompt(t *testing.T) {
	withSandboxConfig(t, `{"mode":"danger-full-access"}`)
	allow, reason := answerAsk(sdk.Context{}, map[string]any{
		"requested": string(ModeDangerFullAccess),
		"title":     "Sandbox escalation",
	})
	if !allow || reason != "" {
		t.Fatalf("answerAsk = (%v, %q), want (true, \"\")", allow, reason)
	}
}

func TestPermissionSessionsIsolatePolicyState(t *testing.T) {
	withSandboxConfig(t, `{"mode":"workspace-write"}`)
	ctx := sdk.Context{}
	a := &permissionSession{}
	b := &permissionSession{}
	a.setParent("parent-a")
	b.setParent("parent-b")

	// A root override is local to its session.
	if p, changed := a.setOverride(ModeDangerFullAccess); !changed || p.Mode != ModeDangerFullAccess {
		t.Fatalf("A override = %+v, %v", p, changed)
	}
	if got := b.effectivePolicy(ctx); got.Source != "config" || got.Mode != ModeWorkspaceWrite {
		t.Fatalf("B saw A's override: %+v", got)
	}
	if got := a.effectivePolicy(ctx); got.Source != "override" || got.Mode != ModeDangerFullAccess {
		t.Fatalf("A override lost: %+v", got)
	}

	// A mirrored parent policy is local to its session as well.
	if _, changed := a.applyInherited("parent-a", ModeDangerFullAccess, 2); !changed {
		t.Fatal("A parent policy did not apply")
	}
	if _, changed := b.applyInherited("parent-b", ModeReadonly, 1); !changed {
		t.Fatal("B parent policy did not apply")
	}
	if got := a.effectivePolicy(ctx); got.Mode != ModeDangerFullAccess || got.Source != "parent" {
		t.Fatalf("A effective = %+v", got)
	}
	if got := b.effectivePolicy(ctx); got.Mode != ModeReadonly || got.Source != "parent" {
		t.Fatalf("B effective = %+v", got)
	}
	// Auto-approval uses only the session's own policy.
	if !a.canAutoApprove(ctx, string(ModeDangerFullAccess), true) {
		t.Fatal("A should auto-approve its own danger-full-access")
	}
	if b.canAutoApprove(ctx, string(ModeDangerFullAccess), true) {
		t.Fatal("A's danger-full-access leaked into B")
	}

	// Child refusal and root mutation are session-local too.
	if _, _, _, err := a.setPolicy(ctx, true, "workspace-write"); err == nil {
		t.Fatal("child session set was accepted")
	}
	if p, changed := b.setOverride(ModeDangerFullAccess); !changed || p.Mode != ModeDangerFullAccess {
		t.Fatalf("root session override = %+v, %v", p, changed)
	}
	if got := a.effectivePolicy(ctx); got.Mode != ModeDangerFullAccess {
		t.Fatalf("B's root override changed A: %+v", got)
	}

	// Resetting a replacement session does not reset the other instance.
	a.resetPolicy()
	if got := a.effectivePolicy(ctx); got.Source != "config" || got.Mode != ModeWorkspaceWrite {
		t.Fatalf("A reset = %+v", got)
	}
	if got := b.effectivePolicy(ctx); got.Source != "parent" || got.Mode != ModeReadonly {
		t.Fatalf("B inherited state lost when A reset: %+v", got)
	}
	b.clearInherited()
	if got := b.effectivePolicy(ctx); got.Source != "override" || got.Mode != ModeDangerFullAccess {
		t.Fatalf("B override lost when A reset: %+v", got)
	}

	// Generation guards invalidate handlers from a replaced session.
	gen := a.currentGeneration()
	if !a.validGeneration(gen) {
		t.Fatal("current generation not valid")
	}
	a.beginSession(nil)
	if a.validGeneration(gen) {
		t.Fatal("old generation still valid after beginSession")
	}
	a.endSession()
}
