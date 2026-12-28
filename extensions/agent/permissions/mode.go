package permissions

// The permission model is the sandbox's three permission modes — the same
// modes the Package's shell extension enforces around every spawn. This
// extension owns them: it reads the configured mode from
// <config-home>/agent/sandbox.json (the file the shell reads its runner
// settings from), publishes it on the event bus, and puts the shell's
// escalation prompts in front of the user — the prompts originate here, in
// the session that has the UI.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// Mode is one of the sandbox permission modes, in escalation order.
type Mode string

const (
	ModeReadonly         Mode = "read-only"
	ModeWorkspaceWrite   Mode = "workspace-write"
	ModeDangerFullAccess Mode = "danger-full-access"
)

// Modes lists every mode, cheapest privileges first — the dialog's and the
// shell's `/sandbox` command's order.
var Modes = []Mode{ModeReadonly, ModeWorkspaceWrite, ModeDangerFullAccess}

// defaultMode is the fail-safe when no mode is configured: the sandbox's
// own default (workspace-write), so a missing or broken config can never
// widen or silently disable the model.
const defaultMode = ModeWorkspaceWrite

// loadMode reads the `mode` field of <config-home>/agent/sandbox.json. A
// missing file, a missing or invalid field, or non-object JSON all fall
// back to workspace-write — the same fail-safe the shell's config
// validation applied to that field.
func loadMode(ctx sdk.Context) Mode {
	home, err := ctx.ConfigHome()
	if err != nil {
		return defaultMode
	}
	data, err := os.ReadFile(filepath.Join(home, "agent", "sandbox.json"))
	if err != nil {
		return defaultMode
	}
	var raw struct {
		Mode string `json:"mode"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return defaultMode
	}
	if m := Mode(strings.TrimSpace(raw.Mode)); m == ModeReadonly || m == ModeWorkspaceWrite || m == ModeDangerFullAccess {
		return m
	}
	return defaultMode
}
