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
	"time"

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
// shell's `/permissions` command's order.
var Modes = []Mode{ModeReadonly, ModeWorkspaceWrite, ModeDangerFullAccess}

// defaultMode is the fail-safe when no mode is configured: the sandbox's
// own default (workspace-write), so a missing or broken config can never
// widen or silently disable the model.
const defaultMode = ModeWorkspaceWrite

// defaultPromptTimeout is how long a permission prompt waits for an answer
// before it denies: two minutes is long enough to read the ask and decide,
// and an abandoned dialog can neither hold the shell's ask open forever nor
// let a wider mode through.
const defaultPromptTimeout = 120 * time.Second

// maxPromptTimeout caps a configured prompt timeout below the shell's own
// ask deadline (300s): the prompt must give up and answer deny before the
// shell gives up and fails closed, so a larger configured value is clamped
// instead of being allowed to lose that race.
const maxPromptTimeout = 240 * time.Second

// readSandbox reads <config-home>/agent/sandbox.json — the file both
// extensions read their permission settings from — or returns nil when it
// is missing or unreadable, so each caller can fall back fail-safe.
func readSandbox(ctx sdk.Context) []byte {
	home, err := ctx.ConfigHome()
	if err != nil {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(home, "agent", "sandbox.json"))
	if err != nil {
		return nil
	}
	return data
}

// loadMode reads the `mode` field of <config-home>/agent/sandbox.json. A
// missing file, a missing or invalid field, or non-object JSON all fall
// back to workspace-write — the same fail-safe the shell's config
// validation applied to that field.
func loadMode(ctx sdk.Context) Mode {
	data := readSandbox(ctx)
	if data == nil {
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

// loadPromptTimeout reads `promptTimeoutSeconds` of the same file: how long
// a permission prompt waits for an answer before it denies. Zero, negative,
// a wrong JSON shape or a missing file all mean the default; a value above
// the cap clamps to it. The shell ignores the field — it only reads `mode`
// and its runner settings — so the two share one file without sharing a
// schema.
func loadPromptTimeout(ctx sdk.Context) time.Duration {
	data := readSandbox(ctx)
	if data == nil {
		return defaultPromptTimeout
	}
	var raw struct {
		PromptTimeoutSeconds int `json:"promptTimeoutSeconds"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return defaultPromptTimeout
	}
	d := time.Duration(raw.PromptTimeoutSeconds) * time.Second
	if d <= 0 {
		return defaultPromptTimeout
	}
	if d > maxPromptTimeout {
		return maxPromptTimeout
	}
	return d
}
