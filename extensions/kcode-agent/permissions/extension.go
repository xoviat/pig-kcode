package permissions

// The permission model's wiring: at session start this session's link server is up — idempotently, the subagents
// part starts the same server with the same session id (link/) — and the two events the shell drives are bound;
// session shutdown releases them. Everything the two halves of this Package used to trade over pi.events now rides
// the Package's persistent link: the mode, the escalation asks and their verdicts are events on one connection that
// is opened once and stays open.

import (
	"fmt"
	"os"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/link"
)

// The four link event channels between the two extensions of this Package — the names the bus used, so the payloads
// and their handling are unchanged; only the transport moved.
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

	// parentAskOperation carries a child's ask to its parent agent. A
	// delegated child forwards recursively until the root session's UI answers.
	parentAskOperation = "agent:permission.parent-ask"
	// parentAskTimeout leaves transport headroom between the root prompt's
	// 240-second cap and the shell's 300-second fail-closed deadline.
	parentAskTimeout = maxPromptTimeout + 10*time.Second
)

// The link subscriptions this session bound, unsubscribed at session_shutdown.
var (
	offMu sync.Mutex
	offs  []func()
)

// Register wires the permission model onto e: session start brings the link up and binds the endpoints, session
// shutdown releases them.
func Register(e *sdk.Extension) {
	e.OnEvent(sdk.EventSessionStart, func(ctx sdk.Context, _ map[string]any) (any, error) {
		if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
			_ = link.Start(sid)
		}
		bindLink(ctx)
		publishMode(ctx, "session-start")
		return nil, nil
	})
	e.OnEvent(sdk.EventSessionShutdown, func(ctx sdk.Context, _ map[string]any) (any, error) {
		releaseLink()
		link.Stop()
		return nil, nil
	})
}

// publishMode hands the shell the configured mode. With the shell not yet connected the emit fails and the shell's
// own request (or its next one) picks the mode up instead — the same "one of the two paths lands" the bus had.
func publishMode(ctx sdk.Context, cause string) {
	payload := map[string]any{"mode": string(loadMode(ctx)), "cause": cause}
	if sid, err := ctx.SessionManager().GetSessionID(); err == nil && sid != "" {
		payload["session"] = sid
	}
	_ = link.Emit(modeChannel, payload)
}

// bindLink binds the two events the shell drives. A previous session's subscriptions are released first, so a
// reload never answers twice.
func bindLink(ctx sdk.Context) {
	var bound []func()
	bound = append(bound, link.On(modeRequestChannel, func(any) {
		publishMode(ctx, "request")
	}))
	bound = append(bound, link.On(askChannel, func(data any) {
		handleAsk(ctx, data)
	}))
	bound = append(bound, link.OnOperation(parentAskOperation, func(_ string, request map[string]any) (any, error) {
		allow, reason := answerAsk(ctx, request)
		return map[string]any{"allow": allow, "reason": reason}, nil
	}))
	offMu.Lock()
	old := offs
	offs = bound
	offMu.Unlock()
	for _, o := range old {
		o()
	}
}

// releaseLink unsubscribes both endpoints.
func releaseLink() {
	offMu.Lock()
	old := offs
	offs = nil
	offMu.Unlock()
	for _, o := range old {
		o()
	}
}

// handleAsk answers the local shell off the link reader goroutine. A prompt
// may wait for a person; it must not stall status, mode, or control events.
func handleAsk(ctx sdk.Context, data any) {
	raw, _ := data.(map[string]any)
	id, _ := raw["id"].(string)
	if id == "" {
		return
	}
	go func() {
		allow, reason := answerAsk(ctx, raw)
		_ = link.Emit(answerChannel, map[string]any{
			"id": id, "allow": allow, "reason": reason,
		})
	}()
}

// answerAsk routes every delegated child's prompt through the agent
// extension hierarchy. Only the root session displays the dialog; a missing
// parent, malformed response, or timeout denies and executes nothing.
func answerAsk(ctx sdk.Context, raw map[string]any) (bool, string) {
	if parent := os.Getenv("PIG_PARENT_SESSION"); parent != "" {
		own, err := ctx.SessionManager().GetSessionID()
		if err != nil || own == "" {
			return false, "the child has no session id for parent permission routing"
		}
		return forwardPermissionAsk(parent, own, raw)
	}
	title, _ := raw["title"].(string)
	if title == "" {
		summary, _ := raw["summary"].(string)
		title = "Sandbox escalation: allow this command?\n\n" + summary
	}
	return permissionPrompt(ctx, title)
}

func forwardPermissionAsk(parent, own string, raw map[string]any) (bool, string) {
	data, err := link.RequestParent(parent, own, parentAskOperation, raw, parentAskTimeout)
	if err != nil {
		return false, fmt.Sprintf("parent permission prompt failed: %v", err)
	}
	answer, _ := data.(map[string]any)
	allow, ok := answer["allow"].(bool)
	if !ok {
		return false, "parent permission prompt returned a malformed verdict"
	}
	reason, _ := answer["reason"].(string)
	return allow, reason
}
