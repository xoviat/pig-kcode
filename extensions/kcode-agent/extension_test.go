package pigkcode

import "testing"

// The single factory wires everything: constructing it runs all four Register
// functions, which is where a duplicate tool, command, renderer or event
// registration would surface, and the host loads the extension under the
// name the Package publishes.
func TestExtensionRegistersAllFour(t *testing.T) {
	e := Extension()
	if e == nil {
		t.Fatal("Extension() returned nil")
	}
	if got := e.Name(); got != "kcode-agent" {
		t.Fatalf("extension name: got %q, want kcode-agent", got)
	}
}
