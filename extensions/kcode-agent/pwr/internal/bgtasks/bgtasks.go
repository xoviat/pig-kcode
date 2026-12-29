// Package bgtasks subscribes to a kcode-shell session's task busy state
// over the Package's persistent link (link/): the extension adapts that
// connection to the [Bus] below, so this package — and its tests — never
// see the transport.
//
// Two channels carry everything, both as plain JSON values:
//
//	kcode-shell:status          ← this extension listens: the busy state
//	                               as it changes, the session's initial
//	                               state, and the answer to a request
//	kcode-shell:status.request  → this extension emits: "what is the
//	                               status now?"
//
// The bus is fire-and-forget — [Bus.Emit] returns no value — so the
// handshake is a request answered as another event: [Subscribe] listens,
// waits one [Options.RequestInterval] for the status kcode-shell emits
// from its own session_start, and only then asks — repeating the request
// every interval until a status arrives or [Options.WaitWindow] runs out.
// The order of the two session_starts is the host's to choose, so the
// wait is right either way: a plugin that started earlier speaks first
// and is never asked, one that starts later is caught by the retries.
//
// The subscription is the capability probe, exactly as the link's was: a
// session without the plugin has nobody on [RequestChannel] and nothing
// ever emitted on [StatusChannel], so [Subscribe] fails after the wait
// window and the caller simply never holds the machine awake for
// background tasks. Detection and feature-gating are the same attempt;
// nothing inspects installs or versions.
//
// What the bus cannot tell a subscriber is that the plugin went away: an
// emit with no listener does nothing and reports nothing, so there is no
// EOF to notice. [Watch] therefore proves the plugin is alive while the
// hold is up — [Options.IdleRequest] of silence costs a request, and
// [Options.ProbeTimeout] of silence after that releases the hold. Any
// status received resets the clock, and a later status takes the hold
// again, so a plugin that comes back is not missed.
package bgtasks

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// The two endpoints of the protocol. Both are named after the plugin that
// owns them, as one bus is shared by every extension of the session.
const (
	// StatusChannel is where kcode-shell sends: busy-state flips, the
	// session's initial status, and the answer to a request.
	StatusChannel = "kcode-shell:status"
	// RequestChannel is where kcode-shell listens: an emit here is
	// answered with one status on [StatusChannel].
	RequestChannel = "kcode-shell:status.request"
)

// statusEvent is the payload's `event` field: every emission the plugin
// makes carries it, and anything else on the channel is not its status.
const statusEvent = "status"

// Defaults for the zero value of [Options].
const (
	// DefaultWaitWindow bounds the wait for the first status: the window
	// the link's dial took, for the same reason — kcode-shell arms its
	// bus inside its own session_start, whose order relative to this
	// extension's is the host's to choose.
	DefaultWaitWindow = 30 * time.Second
	// DefaultRequestInterval is the pause between requests while waiting
	// for the first status.
	DefaultRequestInterval = 500 * time.Millisecond
	// DefaultIdleRequest is how long a hold may hear nothing from the
	// plugin before it asks for the status again: the keepalive that
	// stands in for the link's EOF.
	DefaultIdleRequest = 10 * time.Minute
	// DefaultProbeTimeout is how long a request may go unanswered before
	// the hold is released — a busy state nobody can retract must not
	// keep the machine up.
	DefaultProbeTimeout = 30 * time.Second
)

// ErrStopped reports that the caller closed [Options.Stop] while Subscribe
// was still waiting for the first status. The caller asked for this, so it
// is not a failure to report.
var ErrStopped = errors.New("subscription attempt stopped")

// ErrNoStatus reports that nothing arrived within [Options.WaitWindow]:
// the plugin is not installed in this session, or it predates the status
// link. That is the expected answer in a session without
// kcode-shell — a subscription that never happens, not a fault.
var ErrNoStatus = errors.New("no kcode-shell status")

// errNoBus is what [Subscribe] reports without a bus to subscribe
// through: nothing could ever be heard, so the attempt must not be
// mistaken for an absent plugin.
var errNoBus = errors.New("no event bus")

// Bus is the slice of the transport this subscription needs. The
// extension adapts the Package's link to it, so this package — and its
// tests — never import the SDK and can drive a subscription entirely by
// hand.
type Bus interface {
	// On subscribes handler to channel and returns an idempotent
	// unsubscribe function. A failure to register leaves nothing
	// subscribed.
	On(channel string, handler func(data any)) (unsubscribe func(), err error)
	// Emit delivers data to every listener of channel and returns when
	// each of them has finished.
	Emit(channel string, data any) error
}

// Options tunes one Subscribe attempt. Its zero value uses the defaults
// and never aborts early.
type Options struct {
	// WaitWindow bounds the wait for the first status.
	WaitWindow time.Duration
	// RequestInterval is the pause between requests while waiting.
	RequestInterval time.Duration
	// IdleRequest is how long a busy hold may hear nothing before it
	// asks for the status again.
	IdleRequest time.Duration
	// ProbeTimeout is how long it then waits for an answer before it
	// releases the hold.
	ProbeTimeout time.Duration
	// Stop, when closed, abandons the attempt with ErrStopped. A nil
	// channel never stops it.
	Stop <-chan struct{}
	// Logf receives the subscription's diagnostics (the handshake, a
	// request that failed to emit, a released hold). nil discards them.
	Logf func(format string, args ...any)
}

func (o Options) withDefaults() Options {
	if o.WaitWindow <= 0 {
		o.WaitWindow = DefaultWaitWindow
	}
	if o.RequestInterval <= 0 {
		o.RequestInterval = DefaultRequestInterval
	}
	if o.IdleRequest <= 0 {
		o.IdleRequest = DefaultIdleRequest
	}
	if o.ProbeTimeout <= 0 {
		o.ProbeTimeout = DefaultProbeTimeout
	}
	return o
}

// Subscribe listens on [StatusChannel] and asks for this session's status
// until one arrives, then returns the watch that delivers every status
// after it.
//
// It fails with [ErrStopped] when opts.Stop closes, with [ErrNoStatus]
// when the wait window runs out (no plugin, or one too old for the bus),
// or with the registration error when the host refuses the listener. No
// watch is returned on failure, so nothing stays subscribed.
func Subscribe(bus Bus, opts Options) (*Watch, error) {
	if bus == nil {
		return nil, fmt.Errorf("kcode-shell status subscription: %w", errNoBus)
	}
	opts = opts.withDefaults()
	w := &Watch{
		bus:  bus,
		opts: opts,
		in:   newSlot(),
		out:  newSlot(),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	unsubscribe, err := bus.On(StatusChannel, w.receive)
	if err != nil {
		return nil, fmt.Errorf("kcode-shell status subscription: %w", err)
	}
	w.unsubscribe = unsubscribe

	wait := time.NewTimer(opts.WaitWindow)
	defer wait.Stop()
	ask := time.NewTicker(opts.RequestInterval)
	defer ask.Stop()
	select {
	case <-opts.Stop:
		w.abort()
		return nil, ErrStopped
	default:
	}
	// The first request waits one interval. kcode-shell emits a status of
	// its own from its session_start (`cause:"session-start"`), so in the
	// common case it arrives without being asked for; the plugin may also
	// be starting its session right now, and asking into that silence is
	// harmless — the retries below cover a plugin that takes longer than
	// this to arm its bus.
	for {
		select {
		case busy := <-w.in.ch:
			w.Busy = busy
			go w.serve(busy)
			return w, nil
		case <-ask.C:
			w.ask()
		case <-opts.Stop:
			w.abort()
			return nil, ErrStopped
		case <-wait.C:
			w.abort()
			return nil, fmt.Errorf(
				"%w after %s (the plugin is not installed, or predates the status link)",
				ErrNoStatus, opts.WaitWindow)
		}
	}
}

// Watch is one established subscription. Busy is the status the handshake
// snapshotted; [Watch.Next] delivers every status after it.
type Watch struct {
	// Busy is the busy state at subscribe time, so a task already running
	// counts from the first moment.
	Busy bool

	bus         Bus
	opts        Options
	in          *slot // listener → handshake and reader
	out         *slot // reader → Next
	stop        chan struct{}
	done        chan struct{}
	unsubscribe func()
	closeOnce   sync.Once
	// askFailed logs a failed request emit once: the handshake retries
	// it every RequestInterval, and one line of context is all a broken
	// connection is worth. Written only by the goroutine that asks, and
	// the handshake hands that role to serve with `go`, so the two never
	// overlap.
	askFailed bool
}

// slot is a one-deep, latest-wins hand-off.
//
// It is one deep because the writer is a bus listener: the host runs
// listeners in order and one that does not return blocks its emitter, so
// kcode-shell' emitter thread — which is what every other extension's
// statuses arrive on — must never wait for this reader. It is
// latest-wins because a status is a state, not a log: a reader that has
// fallen behind needs the newest one, and the states it skipped are
// already described by it.
type slot struct {
	mu sync.Mutex
	ch chan bool
}

func newSlot() *slot { return &slot{ch: make(chan bool, 1)} }

// put hands v to the reader and returns without ever blocking: it makes
// room by dropping the state that was waiting, never the one it is
// carrying.
func (s *slot) put(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		select {
		case s.ch <- v:
			return
		default:
		}
		select {
		case <-s.ch:
		default:
		}
	}
}

// receive is the listener the host dispatches to. A payload it cannot
// read is not a state this subscription may act on, so it is skipped.
func (w *Watch) receive(data any) {
	busy, ok := parse(data)
	if !ok {
		return
	}
	w.in.put(busy)
}

// ask emits one request for the current status. The bus reports no
// listener, so an absent plugin costs nothing but this emit; a real
// failure (no connection to the host) is logged once, not once per ask.
func (w *Watch) ask() {
	if err := w.bus.Emit(RequestChannel, map[string]any{}); err != nil && w.opts.Logf != nil && !w.askFailed {
		w.askFailed = true
		w.opts.Logf("kcode-shell status request failed: %v", err)
	}
}

// abort ends a Subscribe that never produced a watch: the listener is
// removed and the handshake's reader (which never started) is closed off.
// Subscribe returns no watch on this path, so [Watch.Close] never follows.
func (w *Watch) abort() {
	w.unsubscribe()
	close(w.done)
}

// serve is the reader goroutine. It forwards every status to [Watch.Next]
// and, while the hold is up, keeps the plugin's liveness probes armed.
// It ends only when the caller closes the watch.
func (w *Watch) serve(busy bool) {
	defer close(w.done)

	// last is when the plugin was last heard from. The handshake status
	// counts, so a hold taken at session start is not probed for the
	// whole first IdleRequest.
	last := time.Now()
	// asked is when the last request went out; zero while none is
	// outstanding, which is the only state in which the keepalive arms.
	var asked time.Time

	for {
		var probe, answer <-chan time.Time
		if busy && asked.IsZero() {
			probe = time.After(time.Until(last.Add(w.opts.IdleRequest)))
		}
		if !asked.IsZero() {
			answer = time.After(time.Until(asked.Add(w.opts.ProbeTimeout)))
		}
		select {
		case state := <-w.in.ch:
			last, busy, asked = time.Now(), state, time.Time{}
			w.out.put(state)
		case <-probe:
			// The hold is up and the plugin has been silent for
			// IdleRequest: ask whether it is still there.
			w.ask()
			asked = time.Now()
		case <-answer:
			// Asked and heard nothing: kcode-shell is gone, or its
			// request endpoint never registered. Release the hold — a
			// busy state nobody can retract must not keep the machine
			// up — and go back to listening, so a plugin that comes
			// back (or a task that starts) takes it again.
			busy, asked = false, time.Time{}
			w.out.put(false)
			if w.opts.Logf != nil {
				w.opts.Logf(
					"kcode-shell status: no update within %s of a request; releasing the background-task hold",
					w.opts.ProbeTimeout)
			}
		case <-w.stop:
			return
		}
	}
}

// Next blocks for the next status. ok is false once the watch has been
// closed: the subscription is over and the caller must stop holding. A
// status already waiting is delivered before the end is reported, so the
// last state the plugin announced is never lost.
func (w *Watch) Next() (busy bool, ok bool) {
	select {
	case busy := <-w.out.ch:
		return busy, true
	default:
	}
	select {
	case busy := <-w.out.ch:
		return busy, true
	case <-w.done:
		return false, false
	}
}

// Close ends the subscription: the host stops dispatching to it and the
// reader leaves, so no hold for background tasks can outlive it. It is
// safe to call from any goroutine and more than once.
func (w *Watch) Close() error {
	w.closeOnce.Do(func() {
		close(w.stop)
		w.unsubscribe()
		<-w.done
	})
	return nil
}

// parse reads one kcode-shell status payload: the busy state, and ok —
// whether this payload was one at all. Anything else on the channel (a
// foreign frame, a malformed value, an object without the busy state) is
// skipped rather than acted on, the way the link skipped a frame that was
// not a `task-busy` event.
func parse(data any) (bool, bool) {
	object, ok := data.(map[string]any)
	if !ok {
		return false, false
	}
	event, _ := object["event"].(string)
	if event != statusEvent {
		return false, false
	}
	busy, ok := object["busy"].(bool)
	return busy, ok
}
