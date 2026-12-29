// Package bgtasks subscribes to kcode-shell's busy state over the Package's
// persistent link. Initial discovery is one request with a timeout; after
// that, shell status events and the link's disconnect event drive every
// transition. There are no request retries or liveness polls.
package bgtasks

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	StatusChannel     = "kcode-shell:status"
	RequestChannel    = "kcode-shell:status.request"
	DisconnectChannel = "link:shell.disconnected"
	statusEvent       = "status"
)

const DefaultWaitWindow = 30 * time.Second

var (
	ErrStopped  = errors.New("subscription attempt stopped")
	ErrNoStatus = errors.New("no kcode-shell status")
	errNoBus    = errors.New("no event bus")
)

// Bus is the transport slice this subscription needs.
type Bus interface {
	On(channel string, handler func(data any)) (unsubscribe func(), err error)
	Emit(channel string, data any) error
}

// Options tunes initial discovery. Status and disconnect events drive the
// established watch; no timing options are needed for steady-state operation.
type Options struct {
	WaitWindow time.Duration
	Stop       <-chan struct{}
	Logf       func(format string, args ...any)
}

func (o Options) withDefaults() Options {
	if o.WaitWindow <= 0 {
		o.WaitWindow = DefaultWaitWindow
	}
	return o
}

// Subscribe listens before making one snapshot request, then waits for a
// status, disconnect, stop, or timeout. No watcher survives a failed attempt.
func Subscribe(bus Bus, opts Options) (*Watch, error) {
	if bus == nil {
		return nil, fmt.Errorf("kcode-shell status subscription: %w", errNoBus)
	}
	opts = opts.withDefaults()
	w := &Watch{
		bus: bus, opts: opts, in: newSlot(), out: newSlot(),
		gone: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
	unsubscribe, err := bus.On(StatusChannel, w.receive)
	if err != nil {
		return nil, fmt.Errorf("kcode-shell status subscription: %w", err)
	}
	w.unsubscribe = unsubscribe
	disconnect, err := bus.On(DisconnectChannel, func(any) { w.disconnected() })
	if err != nil {
		unsubscribe()
		return nil, fmt.Errorf("kcode-shell disconnect subscription: %w", err)
	}
	w.unsubscribeDisconnect = disconnect

	select {
	case <-opts.Stop:
		w.abort()
		return nil, ErrStopped
	default:
	}
	w.ask()
	wait := time.NewTimer(opts.WaitWindow)
	defer wait.Stop()
	select {
	case busy := <-w.in.ch:
		w.Busy = busy
		go w.serve()
		return w, nil
	case <-w.gone:
		w.abort()
		return nil, fmt.Errorf("%w: the shell disconnected before its first status", ErrNoStatus)
	case <-opts.Stop:
		w.abort()
		return nil, ErrStopped
	case <-wait.C:
		w.abort()
		return nil, fmt.Errorf("%w after %s (the plugin is not installed, or predates the status link)", ErrNoStatus, opts.WaitWindow)
	}
}

// Watch is one established subscription. Busy is the discovery snapshot;
// Next yields subsequent status and disconnect transitions.
type Watch struct {
	Busy bool

	bus                   Bus
	opts                  Options
	in                    *slot
	out                   *slot
	gone                  chan struct{}
	stop                  chan struct{}
	done                  chan struct{}
	unsubscribe           func()
	unsubscribeDisconnect func()
	closeOnce             sync.Once
}

// slot is a non-blocking, one-deep, latest-wins state hand-off.
type slot struct {
	mu sync.Mutex
	ch chan bool
}

func newSlot() *slot { return &slot{ch: make(chan bool, 1)} }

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

func (w *Watch) receive(data any) {
	busy, ok := parse(data)
	if ok {
		w.in.put(busy)
	}
}

func (w *Watch) disconnected() {
	select {
	case w.gone <- struct{}{}:
	default:
	}
}

func (w *Watch) ask() {
	if err := w.bus.Emit(RequestChannel, map[string]any{}); err != nil && w.opts.Logf != nil {
		w.opts.Logf("kcode-shell status request failed: %v", err)
	}
}

func (w *Watch) abort() {
	w.unsubscribe()
	w.unsubscribeDisconnect()
	close(w.done)
}

// serve forwards events until Close. A disconnect releases a busy hold but
// leaves the subscription in place, so a reconnect's next status can take it
// again without any probing.
func (w *Watch) serve() {
	defer close(w.done)
	for {
		select {
		case busy := <-w.in.ch:
			w.out.put(busy)
		case <-w.gone:
			w.out.put(false)
		case <-w.stop:
			return
		}
	}
}

// Next blocks for the next state, or reports false after Close.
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

func (w *Watch) Close() error {
	w.closeOnce.Do(func() {
		close(w.stop)
		w.unsubscribe()
		w.unsubscribeDisconnect()
		<-w.done
	})
	return nil
}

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
