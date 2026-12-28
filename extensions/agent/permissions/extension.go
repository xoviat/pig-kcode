package permissions

// The permission model's wiring: at session start the configured mode is
// published to the shell extension and the two endpoints the shell drives
// are bound; session shutdown releases them. The bus is fire-and-forget —
// Emit returns no value — so every answer travels as another event, and
// both sides subscribe before they ask, in their own session_start: however
// the two starts interleaved, one of the two paths lands.

import (
	"sync"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// The four event-bus channels between the two extensions of this Package.
const (
	// modeChannel (agent → shell): the configured mode, as it changes and
	// as the answer to a request.
	modeChannel = "agent:permission"
	// modeRequestChannel (shell → agent): "what is the mode now?" — the
	// answer rides modeChannel with cause "request".
	modeRequestChannel = "agent:permission.request"
	// askChannel (shell → agent): one escalation ask, carrying the dialog
	// title the shell built (byte-stable, so it reads like the shell's own
	// dialog would).
	askChannel = "agent:permission.ask"
	// answerChannel (agent → shell): the verdict for one ask.
	answerChannel = "agent:permission.answer"
)

// The bus handlers this session bound, unsubscribed at session_shutdown.
var (
	busMu   sync.Mutex
	busOffs []func()
)

// New returns the standalone permissions extension; pig-kcode's factory
// registers it on the shared extension instead.
func New() *sdk.Extension {
	e := sdk.New("agent")
	Register(e)
	return e
}

// Register wires the permission model onto e: session start publishes the
// mode and binds the endpoints, session shutdown releases them.
func Register(e *sdk.Extension) {
	e.OnEvent(sdk.EventSessionStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		bindBus(ctx)
		publishMode(ctx, "session-start")
		return nil, nil
	})
	e.OnEvent(sdk.EventSessionShutdown, func(ctx sdk.Context, _ map[string]any) (any, error) {
		releaseBus()
		return nil, nil
	})
}

// publishMode hands the shell the configured mode.
func publishMode(ctx sdk.Context, cause string) {
	payload := map[string]any{"mode": string(loadMode(ctx)), "cause": cause}
	if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
		payload["session"] = sid
	}
	_ = ctx.Events().Emit(modeChannel, payload)
}

// bindBus subscribes the two endpoints the shell drives. A previous
// session's handlers are released first, so a reload never answers twice.
func bindBus(ctx sdk.Context) {
	var offs []func()
	if off, err := ctx.Events().On(modeRequestChannel, func(sdk.Context, any) error {
		publishMode(ctx, "request")
		return nil
	}); err == nil {
		offs = append(offs, off)
	}
	if off, err := ctx.Events().On(askChannel, func(_ sdk.Context, data any) error {
		handleAsk(ctx, data)
		return nil
	}); err == nil {
		offs = append(offs, off)
	}
	busMu.Lock()
	old := busOffs
	busOffs = offs
	busMu.Unlock()
	for _, o := range old {
		o()
	}
}

// releaseBus unsubscribes both endpoints. The host dropped them with the
// connection when it has already gone, which the call reports and this
// ignores.
func releaseBus() {
	busMu.Lock()
	offs := busOffs
	busOffs = nil
	busMu.Unlock()
	for _, o := range offs {
		o()
	}
}

// handleAsk is the shell's escalation ask: prompt here (prompt.go), where
// the UI is, and answer on the bus. The id travels both ways so the shell
// matches the verdict to its waiting ask; an ask with no id cannot be
// answered and the shell fails closed on its own deadline.
func handleAsk(ctx sdk.Context, data any) {
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	title, _ := raw["title"].(string)
	if title == "" {
		summary, _ := raw["summary"].(string)
		title = "Sandbox escalation: allow this command?\n\n" + summary
	}
	allow, reason := permissionPrompt(ctx, title)
	_ = ctx.Events().Emit(answerChannel, map[string]any{
		"id": id, "allow": allow, "reason": reason,
	})
}
