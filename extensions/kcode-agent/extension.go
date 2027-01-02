// Package pigkcode is the **kcode-agent** extension: one PiG extension that
// provides the functionality of four — pig-pwr (keep the machine awake
// while a run is active), pig-whoami (the model policy and identity in the
// appended system prompt), permissions (the sandbox permission modes, the
// mode published to the Package's shell extension over the Package's
// link and
// the escalation prompts, which originate here) and pi-subagents
// (specialist agents through SDK child sessions).
//
// Each keeps its own package, tests and identity under this directory;
// this file is the single factory the Package loads: one *sdk.Extension
// carrying every handler, tool, command and renderer, registered in the
// order the four extensions used to load in. The SDK dispatches an event
// to every handler it holds, so the four behave exactly as they did as
// separate extensions; the only surface they share is the extension name
// "kcode-agent".
package pigkcode

import (
	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/permissions"
	"github.com/xoviat/pig-kcode/pwr"
	"github.com/xoviat/pig-kcode/subagents"
	"github.com/xoviat/pig-kcode/whoami"
)

// Extension returns the kcode-agent extension: all four factories registered
// on one *sdk.Extension.
func Extension() *sdk.Extension {
	e := sdk.New("kcode-agent")
	wake := pwr.RegisterWithWake(e)
	pig_whoami.Register(e)
	permissions.Register(e)
	pi_subagents.RegisterWithWake(e, wake)
	return e
}
