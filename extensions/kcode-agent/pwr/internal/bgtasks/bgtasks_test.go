package bgtasks

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeBus struct {
	mu        sync.Mutex
	listeners []*fakeListener
	emits     []string
	onErr     error
	answer    func(channel string, data any)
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

func (b *fakeBus) deliver(channel string, data any) {
	b.mu.Lock()
	live := b.liveLocked(channel)
	b.mu.Unlock()
	for _, handler := range live {
		handler(data)
	}
}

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

func payload(busy bool, cause string) map[string]any {
	running := 0.0
	if busy {
		running = 1
	}
	return map[string]any{"event": "status", "busy": busy, "running": running, "session": "session-1", "cause": cause}
}

type delivery struct {
	busy bool
	ok   bool
}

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
		t.Fatal("timed out waiting for a status event")
		return delivery{}
	}
}

func answeringBus(busy bool) *fakeBus {
	b := &fakeBus{}
	b.answer = func(channel string, data any) {
		if channel == RequestChannel {
			b.deliver(StatusChannel, payload(busy, "request"))
		}
	}
	return b
}

func handshake(t *testing.T, b *fakeBus) *Watch {
	t.Helper()
	w, err := Subscribe(b, Options{WaitWindow: 2 * time.Second})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func TestSubscribeUsesOneRequestAndStreamsEvents(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b)
	if !w.Busy || b.count(RequestChannel) != 1 {
		t.Fatalf("snapshot busy=%v, requests=%d", w.Busy, b.count(RequestChannel))
	}
	ch := reader(w)
	b.deliver(StatusChannel, payload(false, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || got.busy {
		t.Fatalf("flip = %+v", got)
	}
	b.deliver(StatusChannel, payload(true, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || !got.busy {
		t.Fatalf("flip = %+v", got)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got := nextStatus(t, ch, time.Second); got.ok {
		t.Fatal("closed watch is still delivering")
	}
	if !b.unsubscribed() {
		t.Fatal("Close left a listener registered")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSubscribeReportsAbsentPluginAfterOneRequest(t *testing.T) {
	b := &fakeBus{}
	w, err := Subscribe(b, Options{WaitWindow: 30 * time.Millisecond})
	if w != nil || !errors.Is(err, ErrNoStatus) {
		t.Fatalf("watch=%v err=%v", w, err)
	}
	if got := b.count(RequestChannel); got != 1 {
		t.Fatalf("requests=%d, want exactly 1", got)
	}
	if !b.unsubscribed() {
		t.Fatal("failed handshake left listeners")
	}
}

func TestSubscribeReportsRefusedListener(t *testing.T) {
	b := &fakeBus{onErr: errors.New("host refused the listener")}
	w, err := Subscribe(b, Options{})
	if w != nil || err == nil || !strings.Contains(err.Error(), "host refused") {
		t.Fatalf("watch=%v err=%v", w, err)
	}
	if b.count(RequestChannel) != 0 {
		t.Fatal("request emitted without subscribers")
	}
}

func TestSubscribeStopsWhenAsked(t *testing.T) {
	for _, when := range []string{"before", "during"} {
		t.Run(when, func(t *testing.T) {
			b := &fakeBus{}
			stop := make(chan struct{})
			if when == "before" {
				close(stop)
			} else {
				time.AfterFunc(20*time.Millisecond, func() { close(stop) })
			}
			w, err := Subscribe(b, Options{Stop: stop, WaitWindow: time.Second})
			if w != nil || !errors.Is(err, ErrStopped) {
				t.Fatalf("watch=%v err=%v", w, err)
			}
			if !b.unsubscribed() {
				t.Fatal("stopped handshake left listeners")
			}
		})
	}
}

func TestDisconnectReleasesHoldAndReconnectStatusTakesItAgain(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b)
	ch := reader(w)
	b.deliver(DisconnectChannel, nil)
	if got := nextStatus(t, ch, time.Second); !got.ok || got.busy {
		t.Fatalf("disconnect = %+v, want busy=false", got)
	}
	b.deliver(StatusChannel, payload(true, "connect"))
	if got := nextStatus(t, ch, time.Second); !got.ok || !got.busy {
		t.Fatalf("reconnect = %+v, want busy=true", got)
	}
	if got := b.count(RequestChannel); got != 1 {
		t.Fatalf("steady state emitted %d requests, want only discovery", got)
	}
}

func TestListenerNeverWaitsForReader(t *testing.T) {
	b := answeringBus(true)
	_ = handshake(t, b)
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
		t.Fatal("listener blocked behind its reader")
	}
}

func TestMalformedStatusesAreSkipped(t *testing.T) {
	b := answeringBus(true)
	w := handshake(t, b)
	ch := reader(w)
	for _, value := range []any{map[string]any{"event": "other", "busy": true}, "bad", map[string]any{"event": "status"}, nil} {
		b.deliver(StatusChannel, value)
	}
	b.deliver(StatusChannel, payload(false, "flip"))
	if got := nextStatus(t, ch, time.Second); !got.ok || got.busy {
		t.Fatalf("valid status after malformed inputs = %+v", got)
	}
}
