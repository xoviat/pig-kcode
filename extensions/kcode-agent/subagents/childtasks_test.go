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
	defaultBackground.mu.Lock()
	defaultBackground.running, defaultBackground.active = running, active
	defaultBackground.agentActive, defaultBackground.settledClean, defaultBackground.settledUnknown = false, false, false
	defaultBackground.signalLocked()
	defaultBackground.mu.Unlock()
}

func TestBackgroundStatusWaitIsEventDriven(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(0, true)
	noteAgentStart()
	noteBackgroundStatus(1)
	noteAgentSettled() // the turn ended with a background task still running
	answered := make(chan map[string]any, 1)
	go func() { answered <- waitForBackgroundTasks(time.Second) }()
	select {
	case got := <-answered:
		t.Fatalf("running task did not hold the gate: %v", got)
	case <-time.After(20 * time.Millisecond):
	}
	noteBackgroundStatus(0) // the task exits while the session is idle
	select {
	case got := <-answered:
		t.Fatalf("task drain released the gate before a new settled turn: %v", got)
	case <-time.After(20 * time.Millisecond):
	}
	noteAgentStart() // the task notification wakes a new turn
	noteAgentSettled()
	select {
	case got := <-answered:
		if got["running"] != 0 || got["known"] != true {
			t.Fatalf("unexpected completion status: %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("clean settlement did not wake the gate")
	}
}

func TestBackgroundStatusKnownAfterUnknownSettle(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(-1, true)
	noteAgentSettled()
	answered := make(chan map[string]any, 1)
	go func() { answered <- waitForBackgroundTasks(time.Second) }()
	noteBackgroundStatus(0)
	select {
	case got := <-answered:
		if got["known"] != true || got["running"] != 0 {
			t.Fatalf("known empty status did not release the idle settle: %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("known empty status did not wake the gate")
	}
}

func TestUnknownBackgroundStatusIsNotZero(t *testing.T) {
	t.Cleanup(releaseBackgroundStatus)
	setBackgroundStatusForTest(-1, true)
	noteAgentSettled()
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
		if !waitForChildBackgroundTasks("child-1", nil) {
			t.Errorf("gate reported cancellation")
		}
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

func TestChildBackgroundGateRenewsAfterChildTimeout(t *testing.T) {
	oldWait := childTasksWait
	childTasksWait = time.Second
	t.Cleanup(func() { childTasksWait = oldWait; link.Stop() })
	if err := link.Start("gate-timeout"); err != nil {
		t.Fatal(err)
	}
	path, err := link.Path("gate-timeout")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(`{"hello":{"session":"child-timeout"}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)

	var asked atomic.Int32
	renewed := make(chan struct{})
	releaseSecond := make(chan struct{})
	go func() {
		rd := bufio.NewReader(conn)
		for {
			line, err := rd.ReadBytes('\n')
			if err != nil {
				return
			}
			var req map[string]any
			if json.Unmarshal(line, &req) != nil {
				return
			}
			n := asked.Add(1)
			data := map[string]any{"running": 1, "known": true, "timedOut": true}
			if n == 2 {
				close(renewed)
				<-releaseSecond
				data = map[string]any{"running": 0, "known": true}
			}
			out, _ := json.Marshal(map[string]any{"id": req["id"], "ok": true, "data": data})
			_, _ = conn.Write(append(out, '\n'))
		}
	}()
	waitDone := make(chan struct{})
	go func() {
		if !waitForChildBackgroundTasks("child-timeout", nil) {
			t.Errorf("gate reported cancellation")
		}
		close(waitDone)
	}()
	select {
	case <-renewed:
	case <-time.After(time.Second):
		t.Fatal("timed-out wait was not renewed")
	}
	select {
	case <-waitDone:
		t.Fatal("timed-out wait released the gate while a task was still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseSecond)
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("verified empty queue did not release the gate")
	}
	if got := asked.Load(); got != 2 {
		t.Fatalf("gate sent %d operations, want 2", got)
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
	returned := make(chan bool, 1)
	go func() {
		returned <- waitForChildBackgroundTasks("child-cancel", done)
	}()
	select {
	case <-request:
	case <-time.After(time.Second):
		t.Fatal("child received no wait operation")
	}
	close(done)
	select {
	case completed := <-returned:
		if completed {
			t.Fatal("cancellation reported gate completion")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release the parent")
	}
}

func TestChildBackgroundGateSkipsMissingSessionAndUnreachableChild(t *testing.T) {
	if !waitForChildBackgroundTasks("", nil) {
		t.Fatal("missing session should skip the completion gate")
	}
	start := time.Now()
	if !waitForChildBackgroundTasks("no-such-child", nil) {
		t.Fatal("unreachable child should skip the completion gate")
	}
	if time.Since(start) > time.Second {
		t.Fatal("unreachable child held the completion gate")
	}
}

func connectFakeShell(t *testing.T, sessionID string) (net.Conn, *bufio.Reader) {
	t.Helper()
	path, err := link.Path(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte(`{"hello":{"session":"shell-` + sessionID + `","role":"shell"}}` + "\n")); err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	return conn, bufio.NewReader(conn)
}

func TestChildStopAllShellTasksEmitsEventAndWaitsForBoundedAck(t *testing.T) {
	const childID = "stop-child-event"
	sess, err := link.StartSession(childID)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Stop()
	rt := &subagentRuntime{bg: newBackgroundGate()}
	rt.mu.Lock()
	rt.linkSess = sess
	rt.mu.Unlock()
	conn, rd := connectFakeShell(t, childID)
	defer conn.Close()

	events := make(chan map[string]any, 1)
	go func() {
		line, err := rd.ReadBytes('\n')
		if err != nil {
			return
		}
		var frame map[string]any
		if json.Unmarshal(line, &frame) != nil {
			return
		}
		events <- frame
	}()
	answered := make(chan map[string]any, 1)
	go func() { answered <- rt.stopAllShellBackgroundTasks(childID) }()
	var frame map[string]any
	select {
	case frame = <-events:
	case <-time.After(time.Second):
		t.Fatal("shell never received the stop-all event")
	}
	event, _ := frame["event"].(map[string]any)
	if event["channel"] != bgStopAllChannel {
		t.Fatalf("event channel = %v, want %s", event["channel"], bgStopAllChannel)
	}
	data, _ := event["data"].(map[string]any)
	if data["session"] != childID || data["reason"] != "deadline_checkpoint" {
		t.Fatalf("stop-all event data = %v", data)
	}
	requestID, _ := data["requestId"].(string)
	if requestID == "" {
		t.Fatal("stop-all event carried no request id")
	}
	ack, _ := json.Marshal(map[string]any{"event": map[string]any{
		"channel": bgStopAllDoneChannel,
		"data": map[string]any{
			"session": childID, "requestId": requestID, "stopped": 3,
		},
	}})
	if _, err := conn.Write(append(ack, '\n')); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-answered:
		if got["known"] != true || got["stopped"] != 3 {
			t.Fatalf("stop-all result = %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("shell ack did not release the stop-all wait")
	}
	if got := rt.bg.count(); got != 0 {
		t.Fatalf("background gate count after forced stop = %d, want 0", got)
	}
}

func TestChildStopAllShellTasksIsBoundedWhenShellDoesNotAck(t *testing.T) {
	oldWait := childStopAllWait
	childStopAllWait = 80 * time.Millisecond
	t.Cleanup(func() { childStopAllWait = oldWait })
	const childID = "stop-child-timeout"
	sess, err := link.StartSession(childID)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Stop()
	rt := &subagentRuntime{bg: newBackgroundGate()}
	rt.mu.Lock()
	rt.linkSess = sess
	rt.mu.Unlock()
	conn, _ := connectFakeShell(t, childID)
	defer conn.Close()
	start := time.Now()
	got := rt.stopAllShellBackgroundTasks(childID)
	if got["timedOut"] != true || got["known"] != false {
		t.Fatalf("unacknowledged stop-all = %v, want bounded timeout", got)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("stop-all wait was not bounded: %v", elapsed)
	}
}

func TestChildLinkStopAllOperationIsParentAndGenerationFenced(t *testing.T) {
	const parentID = "stop-parent"
	const childID = "stop-child-link"
	childSess, err := link.StartSession(childID)
	if err != nil {
		t.Fatal(err)
	}
	defer childSess.Stop()
	rt := &subagentRuntime{bg: newBackgroundGate()}
	rt.mu.Lock()
	rt.linkSess = childSess
	rt.mu.Unlock()
	rt.setParentSessionID(childID)
	rt.setDelegatedParentID(parentID)
	rt.bindLinkOperations()
	t.Cleanup(func() {
		rt.mu.Lock()
		off := rt.linkOpOff
		rt.linkOpOff = nil
		rt.mu.Unlock()
		if off != nil {
			off()
		}
	})
	conn, rd := connectFakeShell(t, childID)
	defer conn.Close()
	go func() {
		line, err := rd.ReadBytes('\n')
		if err != nil {
			return
		}
		var frame map[string]any
		if json.Unmarshal(line, &frame) != nil {
			return
		}
		event, _ := frame["event"].(map[string]any)
		data, _ := event["data"].(map[string]any)
		requestID, _ := data["requestId"].(string)
		ack, _ := json.Marshal(map[string]any{"event": map[string]any{
			"channel": bgStopAllDoneChannel,
			"data": map[string]any{
				"session": childID, "requestId": requestID, "stopped": 2,
			},
		}})
		_, _ = conn.Write(append(ack, '\n'))
	}()
	data, err := link.RequestChild(childID, parentID, bgStopAllOperation, nil, time.Second)
	if err != nil {
		t.Fatalf("parent stop-all operation failed: %v", err)
	}
	answer, _ := data.(map[string]any)
	if answer["known"] != true || answer["stopped"] != float64(2) {
		t.Fatalf("parent stop-all answer = %v", answer)
	}
	if _, err := link.RequestChild(childID, "other-parent", bgStopAllOperation, nil, time.Second); err == nil {
		t.Fatal("stop-all accepted a request from a non-parent session")
	}
	if _, err := link.RequestChild(childID, "", bgStopAllOperation, nil, time.Second); err == nil {
		t.Fatal("stop-all accepted a request without a parent session")
	}
	rt.mu.Lock()
	rt.generation++
	rt.mu.Unlock()
	if _, err := link.RequestChild(childID, parentID, bgStopAllOperation, nil, time.Second); err == nil {
		t.Fatal("stop-all accepted a request after generation replacement")
	}
}
