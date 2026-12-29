package pi_subagents

import (
	"bufio"
	"encoding/json"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/link"
)

func setBackgroundStatusForTest(running int, active bool) {
	bgStatusMu.Lock()
	bgStatusRunning, bgStatusActive = running, active
	signalBackgroundStatusLocked()
	bgStatusMu.Unlock()
}

func TestBackgroundStatusWaitIsEventDriven(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(1, true)
	answered := make(chan map[string]any, 1)
	go func() { answered <- waitForBackgroundTasks(time.Second) }()
	select {
	case got := <-answered:
		t.Fatalf("running task did not hold the gate: %v", got)
	case <-time.After(20 * time.Millisecond):
	}
	setBackgroundStatusForTest(0, true)
	select {
	case got := <-answered:
		if got["running"] != 0 || got["known"] != true {
			t.Fatalf("unexpected completion status: %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("status transition did not wake the gate")
	}
}

func TestUnknownBackgroundStatusIsNotZero(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(-1, true)
	got := waitForBackgroundTasks(20 * time.Millisecond)
	if got["known"] != false || got["timedOut"] != true {
		t.Fatalf("unknown status was treated as a verified empty queue: %v", got)
	}
}

func TestBackgroundDisconnectWakesWaitWithoutClaimingZero(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(2, true)
	answered := make(chan map[string]any, 1)
	go func() { answered <- waitForBackgroundTasks(time.Second) }()
	markBackgroundDisconnected()
	select {
	case got := <-answered:
		if got["known"] != false || got["running"] != 0 {
			t.Fatalf("disconnect was reported as a verified empty queue: %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("disconnect did not wake the completion wait")
	}
}

func TestChildBackgroundGateUsesOneOperation(t *testing.T) {
	oldWait := childTasksWait
	childTasksWait = time.Second
	t.Cleanup(func() { childTasksWait = oldWait; link.Stop() })
	if err := link.Start("gate-child"); err != nil {
		t.Fatal(err)
	}
	path, err := link.Path("gate-child")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(`{"hello":{"session":"child-1"}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let the parent register the hello

	var asked atomic.Int32
	release := make(chan struct{})
	go func() {
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			return
		}
		var req map[string]any
		if json.Unmarshal(line, &req) != nil {
			return
		}
		asked.Add(1)
		if req["op"] != "bg-tasks-wait" {
			t.Errorf("operation = %v", req["op"])
			return
		}
		<-release
		out, _ := json.Marshal(map[string]any{"id": req["id"], "ok": true, "data": map[string]any{"running": 0}})
		_, _ = conn.Write(append(out, '\n'))
	}()
	waitDone := make(chan struct{})
	go func() {
		waitForChildBackgroundTasks("child-1", nil)
		close(waitDone)
	}()
	select {
	case <-waitDone:
		t.Fatal("gate returned before the child's only reply")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("reply did release the gate")
	}
	if got := asked.Load(); got != 1 {
		t.Fatalf("gate sent %d operations, want exactly 1", got)
	}
}

func TestChildBackgroundGateCancellationClosesOperation(t *testing.T) {
	t.Cleanup(link.Stop)
	if err := link.Start("gate-cancel"); err != nil {
		t.Fatal(err)
	}
	path, _ := link.Path("gate-cancel")
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte(`{"hello":{"session":"child-cancel"}}` + "\n"))
	time.Sleep(20 * time.Millisecond)
	request := make(chan struct{})
	go func() {
		_, err := bufio.NewReader(conn).ReadBytes('\n')
		if err == nil {
			close(request)
		}
	}()
	done := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		waitForChildBackgroundTasks("child-cancel", done)
		close(returned)
	}()
	select {
	case <-request:
	case <-time.After(time.Second):
		t.Fatal("child received no wait operation")
	}
	close(done)
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release the parent")
	}
}

func TestChildBackgroundGateSkipsMissingSessionAndUnreachableChild(t *testing.T) {
	waitForChildBackgroundTasks("", nil)
	start := time.Now()
	waitForChildBackgroundTasks("no-such-child", nil)
	if time.Since(start) > time.Second {
		t.Fatal("unreachable child held the completion gate")
	}
}
