package permissions

import (
	"os"
	"path/filepath"
	"testing"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// The mode comes from <config-home>/agent/sandbox.json, and every broken
// shape falls back to workspace-write — the sandbox's fail-safe default,
// so a missing or malformed config can never widen the model or silently
// disable the sandbox.
func TestLoadModeFailsSafe(t *testing.T) {
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	path := filepath.Join(home, "agent", "sandbox.json")
	write := func(body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if got := loadMode(sdk.Context{}); got != ModeWorkspaceWrite {
		t.Errorf("no file: %q, want workspace-write", got)
	}
	for _, c := range []struct {
		body string
		want Mode
	}{
		{`{"mode": "read-only"}`, ModeReadonly},
		{`{"mode": " workspace-write "}`, ModeWorkspaceWrite},
		{`{"mode": "danger-full-access"}`, ModeDangerFullAccess},
		{`{"mode": "superuser"}`, ModeWorkspaceWrite},
		{`{"mode": 5}`, ModeWorkspaceWrite},
		{`{"mode": null}`, ModeWorkspaceWrite},
		{`{}`, ModeWorkspaceWrite},
		{`["read-only"]`, ModeWorkspaceWrite},
		{`{not json`, ModeWorkspaceWrite},
		{`{"mode": "read-only", "probeTimeoutMs": 1500}`, ModeReadonly},
	} {
		write(c.body)
		if got := loadMode(sdk.Context{}); got != c.want {
			t.Errorf("%s: got %q, want %q", c.body, got, c.want)
		}
	}
}

// The three modes are the sandbox's own, in escalation order — the same
// strings the shell's policy parses.
func TestModesAreTheSandboxModes(t *testing.T) {
	got := make([]string, 0, len(Modes))
	for _, m := range Modes {
		got = append(got, string(m))
	}
	want := []string{"read-only", "workspace-write", "danger-full-access"}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Modes[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	if defaultMode != ModeWorkspaceWrite {
		t.Errorf("defaultMode = %q, want workspace-write", defaultMode)
	}
}
