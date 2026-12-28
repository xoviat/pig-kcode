package permissions

// The Package's permission prompt: one escalation ask, Approve or Deny with
// an optional reason. The shell extension sends the ask over the event bus
// (extension.go) because every prompt must originate here — in the session
// that owns the UI — and the shell blocks on the answer, fail-closed.

import (
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// The dialog's two choices, in the escalation ladder's vocabulary.
const (
	approveOption = "Approve"
	denyOption    = "Deny"
)

// permissionPrompt puts one ask in front of the user. Every non-answer — a
// session without a UI, an escape, a dialog error — denies: an approval
// channel that cannot ask must not let a wider mode through.
func permissionPrompt(ctx sdk.Context, title string) (bool, string) {
	if !ctx.HasUI() {
		return false, ""
	}
	selected, ok, err := ctx.Select(title, []string{approveOption, denyOption})
	if err != nil || !ok {
		return false, ""
	}
	if choice, _ := selected.(string); choice == approveOption {
		return true, ""
	}
	reason, rok, _ := ctx.Input("Denial reason", "")
	if r, is := reason.(string); rok && is && strings.TrimSpace(r) != "" {
		return false, strings.TrimSpace(r)
	}
	return false, ""
}
