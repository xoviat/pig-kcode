package pi_subagents_test

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	sub "github.com/xoviat/pig-kcode/subagents"
)

// hostWorkerWake models the parent's keep-awake controller at the host
// boundary: releases leave held true because pwr's release grace bridges the
// completion notice into the parent's triggered turn.
type hostWorkerWake struct {
	mu       sync.Mutex
	active   int
	releases int
	held     bool
	events   []string
}

func (w *hostWorkerWake) AcquireWorker() func() {
	w.mu.Lock()
	if w.active == 0 {
		w.events = append(w.events, "acquire")
	}
	w.active++
	w.held = true
	w.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			if w.active > 0 {
				w.active--
			}
			w.releases++
			w.mu.Unlock()
		})
	}
}

func (w *hostWorkerWake) record(event string) {
	w.mu.Lock()
	w.events = append(w.events, event)
	w.mu.Unlock()
}

func (w *hostWorkerWake) isHeld() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.held
}

func (w *hostWorkerWake) state() (active, releases int, events []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active, w.releases, append([]string(nil), w.events...)
}

// TestSDKParentWorkerHoldSpansChildDisposeAndNotice drives the production
// subagent extension wiring through a real SDK child: the parent's worker hold
// is acquired before launch and still held while the child's session_shutdown
// dispose runs, while the completion notice is sent, and at the completed run's
// handoff.
func TestSDKParentWorkerHoldSpansChildDisposeAndNotice(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	wake := &hostWorkerWake{}
	var f *fakeChildHost
	h := StartHost(t, sub.NewTestExtensionWithWake(wake), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		if method == "childSession.emit" && strings.Contains(mustJSON(args), "session_shutdown") {
			if !wake.isHeld() {
				t.Errorf("child session_shutdown disposed after the parent worker hold dropped")
			}
			wake.record("child-dispose")
		}
		if method == "sendMessage" {
			if !wake.isHeld() {
				t.Errorf("completion notice sent after the parent worker hold dropped")
			}
			wake.record("send")
		}
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "worker-hold"
	f.parentDir = tmp(t)
	f.parentFile = filepath.Join(f.parentDir, "2026_worker-hold.jsonl")
	writeFile(t, f.parentFile, "{\"type\":\"session\",\"id\":\"worker-hold\"}\n")
	h.Fire("session_start", map[string]any{"reason": "startup"})
	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "t"})
	eq(t, failure, "", "launch")
	_ = asyncRunID(t, raw)
	waitForHostCall(t, h, "sendMessage", 5*time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for {
		active, releases, events := wake.state()
		if active == 0 && releases == 1 {
			if len(events) < 3 || events[0] != "acquire" {
				t.Fatalf("worker hold events = %v, want acquire before child events", events)
			}
			dispose, send := -1, -1
			for i, event := range events {
				if event == "child-dispose" && dispose < 0 {
					dispose = i
				}
				if event == "send" && send < 0 {
					send = i
				}
			}
			if dispose < 0 || send < 0 || dispose > send {
				t.Fatalf("worker hold event order = %v, want child-dispose before send", events)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker hold did not settle: active=%d releases=%d events=%v", active, releases, events)
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
}
