package link

import (
	"bufio"
	"encoding/json"
	"net"
	"testing"
	"time"
)

func dialShell(t *testing.T, sessionID string) (net.Conn, *bufio.Reader) {
	t.Helper()
	path, err := Path(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("unix", path, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", sessionID, err)
	}
	if _, err := conn.Write([]byte(`{"hello":{"session":"shell-` + sessionID + `","role":"shell"}}` + "\n")); err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func emitWhenConnected(t *testing.T, s *Session, channel string, data any) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := s.Emit(channel, data)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("shell never connected for %s: %v", s.ID(), err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func readEvent(t *testing.T, rd *bufio.Reader, timeout time.Duration) map[string]any {
	t.Helper()
	type result struct {
		line []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		line, err := rd.ReadBytes('\n')
		ch <- result{line, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("read event: %v", r.err)
		}
		var m map[string]any
		if err := json.Unmarshal(r.line, &m); err != nil {
			t.Fatalf("event %s: %v", r.line, err)
		}
		return m
	case <-time.After(timeout):
		t.Fatal("timed out reading event")
		return nil
	}
}

func TestTwoSessionsKeepIndependentServersSubscriptionsAndOperations(t *testing.T) {
	a, err := StartSession("two-sessions-a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Stop()
	b, err := StartSession("two-sessions-b")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	if a.ID() != "two-sessions-a" || b.ID() != "two-sessions-b" || a == b {
		t.Fatalf("sessions not distinct: %p %p", a, b)
	}

	connA, rdA := dialShell(t, "two-sessions-a")
	defer connA.Close()
	connB, rdB := dialShell(t, "two-sessions-b")
	defer connB.Close()

	gotA := make(chan string, 2)
	gotB := make(chan string, 2)
	offA := a.On("test:event", func(data any) {
		if m, ok := data.(map[string]any); ok {
			gotA <- m["v"].(string)
		}
	})
	defer offA()
	offB := b.On("test:event", func(data any) {
		if m, ok := data.(map[string]any); ok {
			gotB <- m["v"].(string)
		}
	})
	defer offB()

	// Emit from one session reaches only that session's shell, and an inbound
	// event on one listener reaches only its own subscriptions.
	emitWhenConnected(t, a, "test:event", map[string]any{"v": "from-a"})
	if got := readEvent(t, rdA, time.Second); got["event"].(map[string]any)["data"].(map[string]any)["v"] != "from-a" {
		t.Fatalf("shell A got %v", got)
	}
	emitWhenConnected(t, b, "test:event", map[string]any{"v": "from-b"})
	if got := readEvent(t, rdB, time.Second); got["event"].(map[string]any)["data"].(map[string]any)["v"] != "from-b" {
		t.Fatalf("shell B got %v", got)
	}
	if _, err := connA.Write([]byte(`{"event":{"channel":"test:event","data":{"v":"in-a"}}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := connB.Write([]byte(`{"event":{"channel":"test:event","data":{"v":"in-b"}}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-gotA:
		if v != "in-a" {
			t.Errorf("A subscription received %q", v)
		}
	case <-time.After(time.Second):
		t.Fatal("A subscription did not receive its event")
	}
	select {
	case v := <-gotB:
		if v != "in-b" {
			t.Errorf("B subscription received %q", v)
		}
	case <-time.After(time.Second):
		t.Fatal("B subscription did not receive its event")
	}
	select {
	case v := <-gotA:
		t.Fatalf("A subscription received B's event %q", v)
	case <-time.After(50 * time.Millisecond):
	}

	// Operations route through the owning session endpoint.
	opA := a.OnOperation("who", func(child string, _ map[string]any) (any, error) {
		return "op-a:" + child, nil
	})
	defer opA()
	opB := b.OnOperation("who", func(child string, _ map[string]any) (any, error) {
		return "op-b:" + child, nil
	})
	defer opB()
	answerA, err := RequestParent("two-sessions-a", "child-a", "who", nil, time.Second)
	if err != nil || answerA != "op-a:child-a" {
		t.Fatalf("session A operation = (%v, %v)", answerA, err)
	}
	answerB, err := RequestParent("two-sessions-b", "child-b", "who", nil, time.Second)
	if err != nil || answerB != "op-b:child-b" {
		t.Fatalf("session B operation = (%v, %v)", answerB, err)
	}

	// Stopping one session leaves the other's server, shell and handlers alive.
	a.Stop()
	if _, err := connA.Write([]byte(`{"event":{"channel":"test:event","data":{"v":"after-stop"}}}` + "\n")); err == nil {
		// The connection may be closed asynchronously; the important part is B
		// remains fully usable below.
	}
	emitWhenConnected(t, b, "test:event", map[string]any{"v": "b-alive"})
	if got := readEvent(t, rdB, time.Second); got["event"].(map[string]any)["data"].(map[string]any)["v"] != "b-alive" {
		t.Fatalf("shell B event after A stop: %v", got)
	}
	answerB, err = RequestParent("two-sessions-b", "child-b", "who", nil, time.Second)
	if err != nil || answerB != "op-b:child-b" {
		t.Fatalf("B operation after A stop = (%v, %v)", answerB, err)
	}
}

func TestSameSessionStartStopIsReferenceCounted(t *testing.T) {
	one, err := StartSession("ref-session")
	if err != nil {
		t.Fatal(err)
	}
	two, err := StartSession("ref-session")
	if err != nil {
		t.Fatal(err)
	}
	if one != two {
		t.Fatal("two parts of the same session got different endpoints")
	}
	// Releasing one part keeps the server alive for the other.
	one.Stop()
	conn, rd := dialShell(t, "ref-session")
	defer conn.Close()
	emitWhenConnected(t, two, "ref:event", map[string]any{"alive": true})
	if got := readEvent(t, rd, time.Second); got["event"].(map[string]any)["channel"] != "ref:event" {
		t.Fatalf("shell event after one ref released: %v", got)
	}
	two.Stop()
	// The last reference closes the listener: a new dial fails.
	path, _ := Path("ref-session")
	deadline := time.Now().Add(time.Second)
	for {
		if c, err := net.DialTimeout("unix", path, 100*time.Millisecond); err != nil {
			break
		} else {
			_ = c.Close()
		}
		if time.Now().After(deadline) {
			t.Fatal("session listener remained open after the last reference stopped")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// A new logical session with the same id starts clean, with no stale handlers.
	three, err := StartSession("ref-session")
	if err != nil {
		t.Fatal(err)
	}
	defer three.Stop()
	stale := make(chan struct{}, 1)
	three.On("ref:event", func(any) { stale <- struct{}{} })
	conn2, _ := dialShell(t, "ref-session")
	defer conn2.Close()
	if _, err := conn2.Write([]byte(`{"event":{"channel":"ref:event","data":{}}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stale:
	case <-time.After(time.Second):
		t.Fatal("replacement session handler not active")
	}
}

func TestStartingDifferentSessionDoesNotCloseFirst(t *testing.T) {
	first, err := StartSession("first-session")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Stop()
	second, err := StartSession("second-session")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Stop()
	// Both listeners still accept connections and their subscriptions still route.
	for _, id := range []string{"first-session", "second-session"} {
		conn, rd := dialShell(t, id)
		_, _ = conn.Write([]byte(`{"hello":{"session":"x"}}` + "\n"))
		if id == "first-session" {
			emitWhenConnected(t, first, "cross:event", map[string]any{"id": id})
		} else {
			emitWhenConnected(t, second, "cross:event", map[string]any{"id": id})
		}
		_ = readEvent(t, rd, time.Second)
		_ = conn.Close()
	}
}

func TestLegacyStartStopIsReferenceCountedRaceSafe(t *testing.T) {
	const id = "legacy-ref-race"
	held, err := StartSession(id)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			s, err := StartSession(id)
			if err != nil {
				t.Errorf("concurrent StartSession: %v", err)
				return
			}
			s.Stop()
		}
	}()
	for i := 0; i < 20; i++ {
		if err := Start(id); err != nil {
			t.Fatalf("legacy Start: %v", err)
		}
		Stop()
	}
	<-done
	// The held reference keeps the server usable after all other references
	// churned; the listener must still accept a dial.
	conn, rd := dialShell(t, id)
	defer conn.Close()
	emitWhenConnected(t, held, "legacy:event", map[string]any{"alive": true})
	if got := readEvent(t, rd, time.Second); got["event"].(map[string]any)["channel"] != "legacy:event" {
		t.Fatalf("event after legacy churn: %v", got)
	}
}
