package bgtasks

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeBus is the event bus a test drives by hand: listeners it pushes to,
// a record of every emit, and a hook that answers a request the way
// pig-bg-tasks does — from inside the emit, as its emitter thread does.
type fakeBus struct {
	mu        sync.Mutex
	listeners []*fakeListener
	emits     []string
	// firstEmit is when the first emit happened, for the test that proves
	// the handshake waits an interval before asking.
	firstEmit time.Time
	onErr     error
	// answer, when set, runs inside Emit: the seam a test uses to reply
	// on the status channel exactly when a request goes out.
	answer func(channel string, data any)
}

type fakeListener struct {
	channel string
	handler func(any)
	off     bool
}

func (b *fakeBus) On(channel string, handler func(any)) (func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.onErr != nil {
		return func() {}, b.onErr
	}
	l := &fakeListener{channel: channel, handler: handler}
	b.listeners = append(b.listeners, l)
	return func() {
		b.mu.Lock()
		l.off = true
		b.mu.Unlock()
	}, nil
}

func (b *fakeBus) Emit(channel string, data any) error {
	b.mu.Lock()
	b.emits = append(b.emits, channel)
	if b.firstEmit.IsZero() {
		b.firstEmit = time.Now()
	}
	answer := b.answer
	live := b.liveLocked(channel)
	b.mu.Unlock()
	if answer != nil {
		answer(channel, data)
	}
	for _, handler := range live {
		handler(data)
	}
	return nil
}

// deliver pushes one payload to the listeners of channel, the way the host
// does when an extension emits. The answer hook must not run here: a test
// answers a request from inside Emit, never from inside its own delivery.
func (b *fakeBus) deliver(channel string, data any) {
	b.mu.Lock()
	live := b.liveLocked(channel)
	b.mu.Unlock()
	for _, handler := range live {
		handler(data)
	}
}

// liveLocked is the still-subscribed listeners of channel. Callers hold
// b.mu.
func (b *fakeBus) liveLocked(channel string) []func(any) {
	var live []func(any)
	for _, l := range b.listeners {
		if !l.off && l.channel == channel {
			live = append(live, l.handler)
		}
	}
	return live
}

func (b *fakeBus) count(channel string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, emitted := range b.emits {
		if emitted == channel {
			n++
		}
	}
	return n
}

func (b *fakeBus) unsubscribed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, l := range b.listeners {
		if !l.off {
			return false
		}
	}
	return len(b.listeners) > 0
}

// payload is one pig-bg-tasks status, in the shape the host decodes for a
// listener: numbers arrive as float64, exactly as a JSON value would.
func payload(busy bool, cause string) map[string]any {
	running := 0.0
	if busy {
		running = 1
	}
	return map[string]any{
		"event":   "status",
		"busy":    busy,
		"running": running,
		"session": "session-1",
		"cause":   cause,
		"ts":      "2026-12-17T12:00:00Z",
	}
}

// delivery is one answer of [Watch.Next].
type delivery struct {
	busy bool
	ok   bool
}

// reader drains a watch into a channel the test selects on: one reader
// per watch, so no delivery is ever stolen by a second consumer.
func reader(w *Watch) <-chan delivery {
	ch := make(chan delivery, 64)
	go func() {
		for {
			busy, ok := w.Next()
			ch <- delivery{busy: busy, ok: ok}
			if !ok {
				return
			}
		}
	}()
	return ch
}

func nextStatus(t *testing.T, ch <-chan delivery, within time.Duration) delivery {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(within):
		t.Fatalf("no status within %s", within)
		return delivery{}
	}
}

// expectSilence fails if the watch reports anything at all within d: a
// status, or the end of the subscription.
func expectSilence(t *testing.T, ch <-chan delivery, d time.Duration) {
	t.Helper()
	select {
	case got := <-ch:
		if !got.ok {
			t.Fatalf("the subscription ended, want it to keep listening")
		}
		t.Fatalf("an unexpected status arrived (busy=%v), want none within %s", got.busy, d)
	case <-time.After(d):
	}
}

// waitForBusy reads deliveries until one reports want (the newest state
// wins a backlog, but the reader may hand over an older one first).
func waitForBusy(t *testing.T, ch <-chan delivery, want bool, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case got := <-ch:
			if !got.ok {
				t.Fatalf("the subscription ended while waiting for busy=%v", want)
			}
			if got.busy == want {
				return
			}
		case <-deadline:
			t.Fatalf("no busy=%v status within %s", want, within)
		}
	}
}

// answeringBus replies to the first request only — the handshake — and
// then goes quiet, which is what a plugin that disappears looks like.
func answeringBus(once bool) *fakeBus {
	b := &fakeBus{}
	b.answer = func(channel string, data any) {
		if channel != RequestChannel {
			return
		}
		if !once || b.count(RequestChannel) == 1 {
			b.deliver(StatusChannel, payload(true, "request"))
		}
	}
	return b
}

func handshake(t *testing.T, b *fakeBus, opts Options) *Watch {
	t.Helper()
	if opts.WaitWindow == 0 {
		opts.WaitWindow = 2 * time.Second
	}
	if opts.RequestInterval == 0 {
		opts.RequestInterval = 5 * time.Millisecond
	}
	w, err := Subscribe(b, opts)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// pig-bg-tasks emits a status of its own from its session_start
// (`cause:"session-start"`), so a plugin that is already running is taken
// over without a single request.
func TestThePluginsOwnSessionStartStatusIsTakenWithoutAsking(t *testing.T) {
	b := &fakeBus{}
	go func() {
		time.Sleep(5 * time.Millisecond) // the plugin's session_start, after ours
		b.deliver(StatusChannel, payload(false, "session-start"))
	}()
	w, err := Subscribe(b, Options{
		WaitWindow:      2 * time.Second,
		RequestInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if w.Busy {
		t.Fatal("the snapshot is the status that arrived: busy=false")
	}
	if n := b.count(RequestChannel); n != 0 {
		t.Fatalf("asked %d times although the plugin spoke first", n)
	}
}

// The plugin may be starting its session right now, so the first request
// waits a full interval rather than being fired into the silence.
func TestTheFirstRequestWaitsAnInterval(t *testing.T) {
	b := &fakeBus{}
	started := time.Now()
	_, err := Subscribe(b, Options{
		WaitWindow:      600 * time.Millisecond,
		RequestInterval: 150 * time.Millisecond,
	})
	if !errors.Is(err, ErrNoStatus) {
		t.Fatalf("want ErrNoStatus, got %v", err)
	}
	if b.firstEmit.IsZero() {
		t.Fatal("no request went out at all")
	}
	if delay := b.firstEmit.Sub(started); delay < 100*time.Millisecond {
		t.Fatalf("the first request went out after %s, want it to wait the interval", delay)
	}
}

// The handshake's status is the snapshot — a task already running counts
// from the first moment — and every status after it is delivered.
func TestSubscribeSnapshotsTheFirstStatusAndStreamsTheRest(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b, Options{})
	if !w.Busy {
		t.Fatal("the first status is the snapshot: busy=true")
	}
	if n := b.count(RequestChannel); n != 1 {
		t.Fatalf("the handshake asked %d times, want 1 (the first reply settles it)", n)
	}

	ch := reader(w)
	b.deliver(StatusChannel, payload(false, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || got.busy {
		t.Fatalf("flip → busy=false, got ok=%v busy=%v", got.ok, got.busy)
	}
	b.deliver(StatusChannel, payload(true, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || !got.busy {
		t.Fatalf("flip → busy=true, got ok=%v busy=%v", got.ok, got.busy)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := nextStatus(t, ch, time.Second); got.ok {
		t.Fatal("a closed watch reports the end of the subscription")
	}
	if !b.unsubscribed() {
		t.Fatal("Close unsubscribes: the host must stop dispatching")
	}
	// Closing again is harmless — Stop and the reader both try.
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// The plugin arms its bus inside its own session_start, whose order
// relative to this extension's the host chooses, so the handshake asks
// again rather than giving up on the first silence.
func TestSubscribeAsksAgainUntilAStatusArrives(t *testing.T) {
	b := &fakeBus{}
	b.answer = func(channel string, data any) {
		if channel == RequestChannel && b.count(RequestChannel) >= 3 {
			b.deliver(StatusChannel, payload(false, "request"))
		}
	}
	w := handshake(t, b, Options{})
	if w.Busy {
		t.Fatal("the late reply is the snapshot: busy=false")
	}
	if n := b.count(RequestChannel); n < 3 {
		t.Fatalf("asked %d times, want at least 3", n)
	}
}

// A session without pig-bg-tasks: nobody is on the request channel and
// nothing is ever emitted on the status channel. The subscription is the
// capability probe, so this failure is the feature-gate.
func TestSubscribeReportsAnAbsentPlugin(t *testing.T) {
	b := &fakeBus{}
	w, err := Subscribe(b, Options{
		WaitWindow:      60 * time.Millisecond,
		RequestInterval: 10 * time.Millisecond,
	})
	if w != nil {
		t.Fatal("no watch for a session with no plugin")
	}
	if !errors.Is(err, ErrNoStatus) {
		t.Fatalf("want ErrNoStatus, got %v", err)
	}
	if n := b.count(RequestChannel); n < 2 {
		t.Fatalf("asked %d times within the wait window, want the requests retried", n)
	}
	if !b.unsubscribed() {
		t.Fatal("nothing stays subscribed after a failed handshake")
	}
}

// A plugin too old for the status bus answers the same way: no status,
// ever. The registration failure is the third way the attempt fails.
func TestSubscribeReportsARefusedListener(t *testing.T) {
	b := &fakeBus{onErr: errors.New("host refused the listener")}
	w, err := Subscribe(b, Options{WaitWindow: 2 * time.Second})
	if w != nil {
		t.Fatal("no watch when the listener was refused")
	}
	if err == nil || !strings.Contains(err.Error(), "host refused") {
		t.Fatalf("the refusal is reported, got %v", err)
	}
	if n := b.count(RequestChannel); n != 0 {
		t.Fatalf("asked %d times with nothing subscribed to hear the answer", n)
	}
}

// Stop during the handshake abandons it with ErrStopped — the caller
// asked for this, so it is not a failure — and leaves nothing behind.
func TestSubscribeStopsWhenAsked(t *testing.T) {
	for _, when := range []string{"before", "during"} {
		t.Run(when, func(t *testing.T) {
			b := &fakeBus{}
			stop := make(chan struct{})
			if when == "before" {
				close(stop)
			} else {
				go func() {
					time.Sleep(20 * time.Millisecond)
					close(stop)
				}()
			}
			w, err := Subscribe(b, Options{
				Stop:           stop,
				WaitWindow:     2 * time.Second,
				RequestInterval: 5 * time.Millisecond,
			})
			if w != nil {
				t.Fatal("no watch for an abandoned attempt")
			}
			if !errors.Is(err, ErrStopped) {
				t.Fatalf("want ErrStopped, got %v", err)
			}
			if !b.unsubscribed() {
				t.Fatal("nothing stays subscribed after Stop")
			}
		})
	}
}

// The host runs listeners in order and one that does not return blocks its
// emitter — pig-bg-tasks' emitter thread is what every other extension's
// statuses arrive on. A backlog of statuses must therefore never make the
// listener wait, and the reader must end up with the newest state.
func TestTheListenerNeverWaitsForTheReader(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b, Options{})

	fed := make(chan struct{})
	go func() {
		defer close(fed)
		for i := 0; i < 200; i++ {
			b.deliver(StatusChannel, payload(i%2 == 0, "flip"))
		}
	}()
	select {
	case <-fed:
	case <-time.After(2 * time.Second):
		t.Fatal("the listener blocked: the emitter is held with it")
	}

	ch := reader(w)
	// The 200 flips were coalesced to states, not queued: whatever the
	// reader saw first, the newest one is the one it must settle on.
	waitForBusy(t, ch, 199%2 == 0, time.Second)
}

// A payload this subscription cannot read is not a state it may act on.
func TestStatusesThatAreNotOursAreSkipped(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b, Options{})
	ch := reader(w)

	b.deliver(StatusChannel, map[string]any{"event": "other", "busy": true})
	b.deliver(StatusChannel, "not an object")
	b.deliver(StatusChannel, map[string]any{"event": "status"}) // no busy state
	b.deliver(StatusChannel, nil)
	expectSilence(t, ch, 50*time.Millisecond)

	b.deliver(StatusChannel, payload(true, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || !got.busy {
		t.Fatalf("a well-formed status gets through, got %+v", got)
	}
}

// The keepalive: while the hold is up, silence costs a request, and a
// request nobody answers releases the hold — a busy state nobody can
// retract must not keep the machine up. A status that comes later takes
// the hold again, so the plugin coming back is not missed.
func TestTheHoldIsProbedAndReleasedWhenThePluginGoesSilent(t *testing.T) {
	b := answeringBus(true) // answers the handshake, then disappears
	w := handshake(t, b, Options{
		IdleRequest:  20 * time.Millisecond,
		ProbeTimeout: 40 * time.Millisecond,
	})
	ch := reader(w)

	// IdleRequest of silence costs a request…
	waitForEmits(t, b, RequestChannel, 2, 2*time.Second)
	// …and ProbeTimeout without an answer releases the hold.
	if got := nextStatus(t, ch, 2*time.Second); !got.ok || got.busy {
		t.Fatalf("want the hold released (busy=false), got ok=%v busy=%v", got.ok, got.busy)
	}

	// Nothing is probed while the hold is down: an idle session asks no
	// questions it cannot act on.
	asked := b.count(RequestChannel)
	expectSilence(t, ch, 100*time.Millisecond)
	if b.count(RequestChannel) != asked {
		t.Fatal("the subscription kept probing with the hold released")
	}

	// A status that arrives later takes the hold back, and the probing
	// starts over from it.
	b.deliver(StatusChannel, payload(true, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || !got.busy {
		t.Fatalf("want busy=true again, got ok=%v busy=%v", got.ok, got.busy)
	}
	waitForEmits(t, b, RequestChannel, asked+1, 2*time.Second)
}

// A plugin that answers the probe keeps the hold: any status proves it is
// still there, and the release never fires.
func TestAStatusDuringTheProbeKeepsTheHold(t *testing.T) {
	b := &fakeBus{}
	b.answer = func(channel string, data any) {
		if channel == RequestChannel {
			b.deliver(StatusChannel, payload(true, "request"))
		}
	}
	w := handshake(t, b, Options{
		IdleRequest:  10 * time.Millisecond,
		ProbeTimeout: 60 * time.Millisecond,
	})
	ch := reader(w)

	// Five times the release window: a hold that was going to drop on a
	// missed answer would have dropped long before this. An answer is a
	// status like any other and is forwarded, so only busy=false — the
	// release — fails here.
	deadline := time.Now().Add(5 * 60 * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case got := <-ch:
			if !got.ok {
				t.Fatal("the subscription ended although the plugin answered")
			}
			if !got.busy {
				t.Fatal("the hold dropped although the plugin answered")
			}
		case <-time.After(10 * time.Millisecond):
		}
	}
	if n := b.count(RequestChannel); n < 3 {
		t.Fatalf("the hold was probed %d times, want the keepalive running", n)
	}
}

// With the hold down nothing is asked: an idle session must not pay for a
// plugin it is not waiting on.
func TestAnIdleSubscriptionDoesNotProbe(t *testing.T) {
	b := &fakeBus{}
	b.answer = func(channel string, data any) {
		if channel == RequestChannel && b.count(RequestChannel) == 1 {
			b.deliver(StatusChannel, payload(false, "request"))
		}
	}
	w := handshake(t, b, Options{
		IdleRequest:  10 * time.Millisecond,
		ProbeTimeout: 10 * time.Millisecond,
	})
	ch := reader(w)

	time.Sleep(100 * time.Millisecond) // ten times IdleRequest
	if n := b.count(RequestChannel); n != 1 {
		t.Fatalf("asked %d times, want only the handshake", n)
	}
	expectSilence(t, ch, 20*time.Millisecond)
}

// waitForEmits waits until the bus has seen at least want emits on
// channel.
func waitForEmits(t *testing.T, b *fakeBus, channel string, want int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for b.count(channel) < want {
		if time.Now().After(deadline) {
			t.Fatalf("%s emitted %d times, want at least %d", channel, b.count(channel), want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
