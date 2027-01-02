package permissions

import (
	"bufio"
	"net"
	"testing"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

func dialPermissionShell(t *testing.T, sessionID string) (net.Conn, *bufio.Reader) {
	t.Helper()
	path, err := link.Path(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("unix", path, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", sessionID, err)
	}
	if _, err := conn.Write([]byte(`{"hello":{"session":"shell-` + sessionID + `","role":"shell"}}` + "\n")); err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func TestPermissionOverrideSurvivesSameSessionReloadAndResetsForNewSession(t *testing.T) {
	withSandboxConfig(t, `{"mode":"workspace-write"}`)
	ctx := sdk.Context{}
	sess := &permissionSession{}

	sameOld, err := link.StartSession("perm-reload-same")
	if err != nil {
		t.Fatal(err)
	}
	sess.beginSession(sameOld)
	if p, changed := sess.setOverride(ModeDangerFullAccess); !changed || p.Mode != ModeDangerFullAccess {
		t.Fatalf("set override = (%+v, %v)", p, changed)
	}
	sess.endSession()
	// Prior shutdown preserved the override; a same-id reload keeps it.
	sameNew, err := link.StartSession("perm-reload-same")
	if err != nil {
		t.Fatal(err)
	}
	sess.beginSession(sameNew)
	if got := sess.effectivePolicy(ctx); got.Source != "override" || got.Mode != ModeDangerFullAccess {
		t.Fatalf("same-session reload lost override: %+v", got)
	}
	sess.endSession()

	// A different logical session starts from config, never the prior override.
	other, err := link.StartSession("perm-reload-other")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Stop()
	sess.beginSession(other)
	defer sess.endSession()
	if got := sess.effectivePolicy(ctx); got.Source != "config" || got.Mode != ModeWorkspaceWrite {
		t.Fatalf("different session inherited override: %+v", got)
	}
}

func TestDelayedParentPolicyFromReplacedSessionIsDiscarded(t *testing.T) {
	withSandboxConfig(t, `{"mode":"workspace-write"}`)
	ctx := sdk.Context{}
	parentID := "perm-delayed-parent"
	oldChildID := "perm-delayed-old"
	newChildID := "perm-delayed-new"

	parent, err := link.StartSession(parentID)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Stop()
	oldChild, err := link.StartSession(oldChildID)
	if err != nil {
		t.Fatal(err)
	}
	newChild, err := link.StartSession(newChildID)
	if err != nil {
		t.Fatal(err)
	}
	defer newChild.Stop()

	requested := make(chan struct{})
	release := make(chan struct{})
	off := parent.OnOperation(parentPolicyOperation, func(child string, _ map[string]any) (any, error) {
		if child == oldChildID {
			close(requested)
			<-release
		}
		return map[string]any{"mode": string(ModeDangerFullAccess), "source": "parent", "revision": 9}, nil
	})
	defer off()

	sess := &permissionSession{}
	sess.beginSession(oldChild)
	sess.setParent(parentID)
	oldGen := sess.currentGeneration()

	done := make(chan struct{})
	go func() {
		defer close(done)
		refreshFromParent(ctx, sess, parentID, oldChildID, "request", oldGen)
	}()
	select {
	case <-requested:
	case <-time.After(2 * time.Second):
		t.Fatal("old parent policy request never started")
	}

	// Replace the logical session while the old fetch is blocked in flight.
	sess.beginSession(newChild)
	sess.setParent(parentID)
	connNew, rdNew := dialPermissionShell(t, newChildID)
	defer connNew.Close()
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("old refresh did not finish")
	}
	sess.endSession()

	if got := sess.effectivePolicy(ctx); got.Source != "config" || got.Mode != ModeWorkspaceWrite {
		t.Fatalf("stale parent fetch applied to replacement session: %+v", got)
	}
	// The stale refresh must not emit its policy answer through the new
	// session's shell endpoint.
	_ = connNew.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	if line, err := rdNew.ReadBytes('\n'); err == nil {
		t.Fatalf("stale refresh emitted on replacement session shell: %s", line)
	}
}
