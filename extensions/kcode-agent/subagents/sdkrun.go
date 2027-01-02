package pi_subagents

// The SDK child backend: every new run creates a child AgentSession through the Go
// extension SDK (ctx.CreateAgentSession), owned by an AgentSessionRuntime so the child's
// extensions are bound before prompting and disposed with session_shutdown. One child
// session is reused for active steering and follow-up turns; a resume opens the
// persisted session file instead. No pig RPC process is started.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	"github.com/xoviat/pig-kcode/provenance"
)

// childHandle owns one run's child session and runtime. It is created on the run's
// first step and kept alive for queued steering/follow-ups until the run settles or
// the parent session shuts down.
type childHandle struct {
	rt      *subagentRuntime
	run     *runRecord
	spec    *launchSpec
	runtime *sdk.AgentSessionRuntime
	session *sdk.AgentSession
	manager *sdk.SessionManager

	sessionID   string
	sessionFile string
	unsubscribe func()
	mu          sync.Mutex
	disposed    bool
	turn        *childTurn
	disposeOnce sync.Once
	disposeDone chan struct{}
}

// childDisposeTimeout bounds how long a completion or shutdown waits for one
// child's AgentSessionRuntime.Dispose (which can block inside the child's
// session_shutdown handlers). Parent shutdown disposes all children
// concurrently under one shared deadline, not one timeout each.
var childDisposeTimeout = time.Second

// errSessionReplaced fences a child session whose creation completed after its
// logical parent session was shut down or replaced.
var errSessionReplaced = errors.New("the session was replaced before the child session started")

// childTurn is the prompt currently in flight on a reused child session.
type childTurn struct {
	mu   sync.Mutex
	step *stepRecord
	last rpcAssistant
}

func (t *childTurn) setAssistant(a rpcAssistant) {
	t.mu.Lock()
	t.last = a
	text := a.text()
	t.mu.Unlock()
	if t.step != nil {
		t.step.touchLive(boundOutputText(text))
	}
}

func (t *childTurn) setLive(text string) {
	if text == "" {
		return
	}
	if t.step != nil {
		t.step.touchLive(boundOutputText(text))
	}
}

func (t *childTurn) result() rpcAssistant {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last
}

// boundOutputText cuts text as the old child's answer was cut (first lines, then bytes,
// then its marker).
func boundOutputText(text string) string {
	out := &headWriter{max: outputMaxBytes}
	_, _ = out.Write([]byte(text))
	return out.text()
}

func (rt *subagentRuntime) newChildHandle(run *runRecord, spec *launchSpec, st *stepRecord) (*childHandle, error) {
	if rt.currentGeneration() != run.sessionGen {
		return nil, errSessionReplaced
	}
	ctx, ok := rt.context()
	if !ok {
		return nil, errors.New("the session host context is not available")
	}
	if spec == nil {
		return nil, errors.New("the run has no launch specification")
	}
	h := &childHandle{rt: rt, run: run, spec: spec}

	// The session log: open the persisted session for resume/fork, create a new one with
	// the pinned id and parent metadata for a fresh launch, or use an in-memory log when
	// the parent session has no directory.
	var manager sdk.SessionManager
	var err error
	switch {
	case spec.SessionFile != "":
		sessionDir := spec.SessionDir
		var dirPtr *string
		if sessionDir != "" {
			dirPtr = &sessionDir
		}
		manager, err = sdk.SessionManagerOpen(ctx, spec.SessionFile, dirPtr, nil)
	case spec.SessionDir != "":
		if spec.SessionID == "" {
			spec.SessionID = uuidV4()
		}
		id := spec.SessionID
		options := &sdk.NewSessionOptions{ID: &id}
		if parent := rt.parentSessionIDFor(); parent != "" {
			options.ParentSession = &parent
		}
		manager, err = sdk.SessionManagerCreate(ctx, spec.Cwd, &spec.SessionDir, options)
	default:
		manager, err = sdk.SessionManagerInMemory(ctx, spec.Cwd, nil, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("could not create the child session manager: %w", err)
	}
	h.manager = &manager

	// Provenance is written to the log before the session's extensions bind, so the child
	// extension's session_start reads it without any per-child environment mutation.
	prov := provenance.Provenance{
		RunID:           run.id,
		ParentSessionID: rt.parentSessionIDFor(),
		Role:            spec.Agent,
		Depth:           rt.depthForChild() + 1,
	}
	if err := provenance.Append(manager, prov); err != nil {
		return nil, fmt.Errorf("could not persist child provenance: %w", err)
	}

	startReason := "startup"
	if spec.SessionFile != "" {
		if spec.Fork {
			startReason = "fork"
		} else {
			startReason = "resume"
		}
	}
	_, modelObj := run.getResolvedModel()
	if modelObj == nil && spec.Model != nil {
		modelObj = refreshModelObject(ctx, spec.Model)
	}
	tools := spec.toolsOption()
	resources := spec.resourceOptions()
	factory := func(options sdk.CreateAgentSessionRuntimeFactoryOptions) (*sdk.CreateAgentSessionRuntimeResult, error) {
		session, err := ctx.CreateAgentSession(sdk.CreateAgentSessionOptions{
			Cwd:               spec.Cwd,
			Model:             modelObj,
			ThinkingLevel:     spec.ThinkingLevel,
			Tools:             tools,
			Resources:         resources,
			SessionManager:    &manager,
			SessionStartEvent: &sdk.SessionStartEvent{Reason: startReason},
		})
		if err != nil {
			return nil, err
		}
		return &sdk.CreateAgentSessionRuntimeResult{
			Session:              session,
			ModelFallbackMessage: session.ModelFallbackMessage,
		}, nil
	}
	runtime, err := sdk.CreateAgentSessionRuntime(ctx, factory, sdk.CreateAgentSessionRuntimeOptions{
		Cwd: spec.Cwd, SessionManager: manager,
		SessionStartEvent: &sdk.SessionStartEvent{Reason: startReason},
	})
	if err != nil {
		return nil, fmt.Errorf("could not create the child session: %w", err)
	}
	h.runtime = runtime
	h.session = runtime.Session()
	if err := h.session.BindExtensions(); err != nil {
		_ = runtime.Dispose()
		h.session.Dispose()
		return nil, fmt.Errorf("could not bind the child session's extensions: %w", err)
	}

	h.sessionID, h.sessionFile = h.session.SessionID, h.session.SessionFile
	if id, err := manager.GetSessionID(); err == nil && id != "" && h.sessionID == "" {
		h.sessionID = id
	}
	if file, err := manager.GetSessionFile(); err == nil && file != nil && *file != "" && h.sessionFile == "" {
		h.sessionFile = *file
	}
	if h.sessionFile == "" {
		h.sessionFile = spec.SessionFile
	}
	if h.sessionID == "" {
		h.sessionID = spec.SessionID
	}
	spec.SessionID, spec.SessionFile = h.sessionID, h.sessionFile
	run.setLaunchSpec(spec)
	if st != nil {
		if spec.SessionDir != "" || h.sessionFile != "" {
			st.pinSession(spec.SessionDir, h.sessionID)
			st.pinSessionFile(h.sessionFile)
		}
	}

	h.unsubscribe = h.session.Subscribe(h.onEvent)
	if !rt.registerChildForRun(h) {
		// The session was shut down or replaced while CreateAgentSession /
		// BindExtensions was blocked. Dispose this late handle immediately and
		// never start a prompt or publish it as a live child.
		h.disposeWithin(childDisposeTimeout)
		return nil, errSessionReplaced
	}
	return h, nil
}

// onEvent keeps the active turn's last assistant message and live answer current.
func (h *childHandle) onEvent(event map[string]any) {
	h.mu.Lock()
	turn := h.turn
	h.mu.Unlock()
	if turn == nil {
		return
	}
	kind, _ := event["type"].(string)
	switch kind {
	case "message_update":
		if a, ok := eventAssistant(event); ok {
			turn.setLive(a.text())
		}
	case "message_end":
		if a, ok := eventAssistant(event); ok {
			turn.setAssistant(a)
		}
	}
}

func eventAssistant(event map[string]any) (rpcAssistant, bool) {
	msg, ok := event["message"].(map[string]any)
	if !ok || msg == nil {
		return rpcAssistant{}, false
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return rpcAssistant{}, false
	}
	var assistant rpcAssistant
	if json.Unmarshal(raw, &assistant) != nil || assistant.Role != "assistant" {
		return rpcAssistant{}, false
	}
	return assistant, true
}

func (h *childHandle) beginTurn(st *stepRecord) *childTurn {
	turn := &childTurn{step: st}
	h.mu.Lock()
	h.turn = turn
	h.mu.Unlock()
	return turn
}

func (h *childHandle) endTurn(turn *childTurn) {
	h.mu.Lock()
	if h.turn == turn {
		h.turn = nil
	}
	h.mu.Unlock()
}

// steer delivers a steer message into the child session's running turn.
func (h *childHandle) steer(message string) error {
	h.mu.Lock()
	session, disposed := h.session, h.disposed
	h.mu.Unlock()
	if disposed || session == nil {
		return errors.New("the child session is not running")
	}
	return session.Steer(message)
}

type sdkSteerer struct{ handle *childHandle }

func (s sdkSteerer) Steer(message string) error { return s.handle.steer(message) }

// dispose disposes the child session gracefully, bounded so a stuck child
// session_shutdown handler cannot block completion or parent shutdown forever.
func (h *childHandle) dispose() {
	h.disposeWithin(childDisposeTimeout)
}

func (h *childHandle) disposeWithin(timeout time.Duration) bool {
	if h == nil {
		return true
	}
	if timeout <= 0 {
		timeout = childDisposeTimeout
	}
	done := h.startDispose(timeout)
	select {
	case <-done:
		return true
	case <-time.After(timeout + 100*time.Millisecond):
		return false
	}
}

// startDispose starts the graceful disposal once and returns a channel closed
// when the bounded cleanup is complete. AgentSessionRuntime.Dispose emits
// session_shutdown to the child's extensions before disposing the session; if a
// child handler wedges that call past childDisposeTimeout, the host session is
// still released directly so ordinary disposed work does not stay unbounded.
func (h *childHandle) startDispose(timeout time.Duration) <-chan struct{} {
	if h == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	if timeout <= 0 {
		timeout = childDisposeTimeout
	}
	h.disposeOnce.Do(func() {
		h.mu.Lock()
		h.disposed = true
		runtime, session, unsub := h.runtime, h.session, h.unsubscribe
		h.turn = nil
		if unsub != nil {
			unsub()
		}
		done := make(chan struct{})
		h.disposeDone = done
		h.mu.Unlock()
		go func() {
			defer func() {
				h.rt.unregisterChild(h)
				close(done)
			}()
			if runtime == nil {
				if session != nil {
					session.Dispose()
				}
				return
			}
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				_ = runtime.Dispose()
			}()
			select {
			case <-finished:
				if session != nil {
					session.Dispose()
				}
			case <-time.After(timeout):
				// The child's session_shutdown handler did not return. Release the
				// host session directly rather than leaving it open indefinitely.
				if session != nil {
					go session.Dispose()
				}
			}
		}()
	})
	h.mu.Lock()
	done := h.disposeDone
	h.mu.Unlock()
	return done
}

// getChildHandle returns the live handle a continuation reuses.
func (r *runRecord) getChildHandle() *childHandle {
	r.ctrlMu.Lock()
	defer r.ctrlMu.Unlock()
	return r.child
}

func (r *runRecord) setChildHandle(h *childHandle) {
	r.ctrlMu.Lock()
	r.child = h
	r.ctrlMu.Unlock()
}

func (r *runRecord) disposeChild() {
	r.ctrlMu.Lock()
	h := r.child
	r.child = nil
	r.ctrlMu.Unlock()
	if h != nil {
		h.dispose()
	}
}

// startDisposeChild starts the same bounded, generation-safe disposal
// without waiting for it: completion notice delivery must not be delayed by
// a wedged child session_shutdown handler. The disposal goroutine still
// enforces childDisposeTimeout and unregisters the child when it finishes.
func (r *runRecord) startDisposeChild() {
	r.ctrlMu.Lock()
	h := r.child
	r.child = nil
	r.ctrlMu.Unlock()
	if h != nil {
		h.startDispose(childDisposeTimeout)
	}
}

// runSDKChild runs one prompt on the run's SDK child session. The session is created on
// the first step and reused by later follow-up turns; stop/interrupt/deadline close
// run.done, which cancels the prompt's session-owned context.
func runSDKChild(done <-chan struct{}, run *runRecord, st *stepRecord, req childRequest) (childResult, error) {
	rt := run.ownerRuntime()
	spec := run.launchSpec()
	if spec == nil {
		return childResult{}, errors.New("the run has no launch specification")
	}
	handle := run.getChildHandle()
	if handle == nil {
		var err error
		handle, err = rt.newChildHandle(run, spec, st)
		if err != nil {
			return childResult{}, err
		}
		if rt.currentGeneration() != run.sessionGen {
			handle.disposeWithin(childDisposeTimeout)
			return childResult{}, errSessionReplaced
		}
		run.setChildHandle(handle)
	}
	if rt.currentGeneration() != run.sessionGen {
		run.disposeChild()
		return childResult{}, errSessionReplaced
	}
	session := handle.session
	if session == nil {
		return childResult{}, errors.New("the child session is not available")
	}

	if req.OnSteerer != nil {
		req.OnSteerer(sdkSteerer{handle: handle})
	}
	turn := handle.beginTurn(st)
	defer handle.endTurn(turn)

	parent := rt.sessionCtx
	if parent == nil {
		parent = context.Background()
	}
	promptCtx, cancel := context.WithCancel(parent)
	defer cancel()
	var promptMu sync.Mutex
	promptFinished := false
	abortedByDone := false
	if done != nil {
		select {
		case <-done:
			abortedByDone = true
			cancel()
		default:
			stopWatch := make(chan struct{})
			defer close(stopWatch)
			go func() {
				select {
				case <-done:
					promptMu.Lock()
					if !promptFinished {
						abortedByDone = true
						cancel()
					}
					promptMu.Unlock()
				case <-stopWatch:
				}
			}()
		}
	}

	promptErr := session.Prompt(promptCtx, req.Stdin, sdk.PromptOptions{Source: "extension"})
	promptMu.Lock()
	promptFinished = true
	aborted := abortedByDone
	promptMu.Unlock()
	last := turn.result()
	answer := boundOutputText(last.text())

	doneClosed := false
	if done != nil {
		select {
		case <-done:
			doneClosed = true
		default:
		}
	}
	handoffReturned := deadlineHandoffReturned(run.didTimeout(), promptErr, answer, last)
	cancelled := !handoffReturned && (aborted || errors.Is(promptErr, context.Canceled) || parent.Err() != nil || doneClosed)
	if cancelled {
		return childResult{Stdout: answer, Session: handle.sessionFile}, errCancelled
	}
	if promptErr != nil {
		detail := promptErr.Error()
		if detail != "" && detail[len(detail)-1] != '\n' {
			detail += "\n"
		}
		return childResult{Stdout: answer, Stderr: detail, Exit: 1, Session: handle.sessionFile}, nil
	}
	switch last.StopReason {
	case stopReasonError, stopReasonAborted:
		message := last.ErrorMessage
		if message == "" {
			message = "Request " + last.StopReason
		}
		return childResult{Stdout: answer, Stderr: message + "\n", Exit: 1, Session: handle.sessionFile}, nil
	case stopReasonLength:
		return childResult{Stdout: answer, Stderr: truncationNotice, Exit: 1, Session: handle.sessionFile}, nil
	}
	if req.BackgroundTasks {
		if !rt.waitForChildBackgroundTasks(handle.sessionID, done) {
			return childResult{Stdout: answer, Session: handle.sessionFile}, errCancelled
		}
	}
	if req.OnOutput != nil {
		req.OnOutput(answer)
	}
	return childResult{Stdout: answer, Session: handle.sessionFile}, nil
}

// deadlineHandoffReturned distinguishes a normal assistant answer that raced
// the fallback deadline from an actually aborted, empty, or failed response.
func deadlineHandoffReturned(timedOut bool, promptErr error, answer string, last rpcAssistant) bool {
	return timedOut && promptErr == nil && answer != "" &&
		last.StopReason != stopReasonError && last.StopReason != stopReasonAborted && last.StopReason != stopReasonLength
}
