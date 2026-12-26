// Package pigkcode is one PiG extension that provides the functionality of
// four: pig-pwr (keep the machine awake while a run is active), pig-whoami
// (the model policy and identity in the appended system prompt),
// pi-permission-system (allow/ask/deny rules for tool calls) and
// pi-subagents (specialist agents and chains through child pig processes).
//
// Each keeps its own package, tests and identity under this directory;
// this file is the single factory the Package loads: one *sdk.Extension
// carrying every handler, tool, command and renderer, registered in the
// order the four extensions used to load in (pi.extensions "extensions/*"
// resolved alphabetically: pig-pwr, pig-whoami, pi-permission-system,
// pi-subagents). The SDK dispatches an event to every handler it holds, so
// the four behave exactly as they did as separate extensions; the only
// surface they now share is the extension name pig-kcode, which the ports'
// refusal texts already name.
package pigkcode

import (
	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/permissions"
	"github.com/xoviat/pig-kcode/pigpwr"
	"github.com/xoviat/pig-kcode/subagents"
	"github.com/xoviat/pig-kcode/whoami"
)

// Extension returns the pig-kcode extension: all four factories registered
// on one *sdk.Extension.
func Extension() *sdk.Extension {
	e := sdk.New("pig-kcode")
	pig_pwr.Register(e)
	pig_whoami.Register(e)
	pi_permission_system.Register(e)
	pi_subagents.Register(e)
	return e
}
