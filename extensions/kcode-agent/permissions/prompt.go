package permissions

// The Package's permission prompt: one escalation ask, Approve or Deny with
// an optional reason. The shell extension sends the ask over the Package's
// link (extension.go) because every prompt must originate here — in the session
// that owns the UI — and the shell blocks on the answer, fail-closed.

import (
	"fmt"
	"strings"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// The dialog's two choices, in the escalation ladder's vocabulary.
const (
	approveOption = "Approve"
	denyOption    = "Deny"
)

// permissionPrompt puts one ask in front of the user, and gives up on it
// after the configured prompt timeout (mode.go): no answer in time denies
// with a reason that says so, so an abandoned dialog can neither hold the
// shell's ask open forever nor let a wider mode through.
func permissionPrompt(ctx sdk.Context, title string) (bool, string) {
	return withPromptTimeout(loadPromptTimeout(ctx), func() (bool, string) {
		return promptDialog(ctx, title)
	})
}

// withPromptTimeout runs dialog and returns its answer — or, when dialog
// has not answered within timeout, denies with a timeout reason. The dialog
// runs on its own goroutine so the wait can time out; its answer lands in a
// buffered channel that nobody reads again, so a late click changes nothing
// and never blocks.
func withPromptTimeout(timeout time.Duration, dialog func() (bool, string)) (bool, string) {
	type answer struct {
		allow  bool
		reason string
	}
	done := make(chan answer, 1)
	go func() {
		allow, reason := dialog()
		done <- answer{allow: allow, reason: reason}
	}()
	select {
	case a := <-done:
		return a.allow, a.reason
	case <-time.After(timeout):
		return false, timeoutReason(timeout)
	}
}

// timeoutReason is the deny reason an unanswered prompt denies with: the
// reason the shell reports for the call, so "why was this denied" has an
// answer that names the wait rather than an empty refusal.
func timeoutReason(timeout time.Duration) string {
	return fmt.Sprintf("timed out after %s with no answer", timeoutSeconds(timeout))
}

// timeoutSeconds renders a timeout in whole seconds — or, below a second,
// its own string form — so the reason reads "120s", not "2m0s".
func timeoutSeconds(d time.Duration) string {
	if d >= time.Second && d%time.Second == 0 {
		return fmt.Sprintf("%ds", int(d/time.Second))
	}
	return d.String()
}

// dialogMu ensures the root UI never displays overlapping permission
// dialogs. Waiting for the mutex is covered by permissionPrompt's timeout.
var dialogMu sync.Mutex

// promptDialog is the dialog itself: every non-answer — a session without a
// UI, an escape, a dialog error — denies: an approval channel that cannot
// ask must not let a wider mode through.
func promptDialog(ctx sdk.Context, title string) (bool, string) {
	dialogMu.Lock()
	defer dialogMu.Unlock()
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
