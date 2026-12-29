package pi_subagents

// The completion gate (childtasks.go): the parent holds its completion notification until the child reports no
// running background tasks. The replies are what the link carries, the wait is what runs before the notice, and both
// escape hatches — a child that cannot be reached, and a run that is stopped mid-wait — return at once.

import (
	"bufio"
	"encoding/json"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/link"
)

// childTaskCount reads the running count out of a `bg-tasks` reply: JSON numbers, hand-written ints, and anything
// else — an unparsable reply counts as no tasks, so it never holds the notification.
func TestChildTaskCountReadsTheReply(t *testing.T) {
	eq(t, childTaskCount(map[string]any{"running": float64(3)}), 3, "a JSON number")
	eq(t, childTaskCount(map[string]any{"running": 3}), 3, "a hand-written int")
	eq(t, childTaskCount(map[string]any{"running": nil}), 0, "a null")
	eq(t, childTaskCount(map[string]any{}), 0, "no count")
	eq(t, childTaskCount(nil), 0, "no reply")
	eq(t, childTaskCount("nonsense"), 0, "not an object")
}

// The wait holds the parent until the child answers zero: it asks, polls a nonzero answer, and returns on zero. A
// child that cannot be reached returns at once — its tasks died with it — and an empty session id never asks.
func TestBackgroundTasksGateTheWait(t *testing.T) {
	oldPoll, oldWait := childTasksPoll, childTasksWait
	childTasksPoll, childTasksWait = 10*time.Millisecond, 5*time.Second
	t.Cleanup(func() { childTasksPoll, childTasksWait = oldPoll, oldWait })

	t.Run("an empty session id is skipped", func(t *testing.T) {
		waitForChildBackgroundTasks("", nil)
	})

	t.Run("an unreachable child returns at once", func(t *testing.T) {
		start := time.Now()
		waitForChildBackgroundTasks("no-such-child", nil)
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("waited %s for a child that does not exist", elapsed)
		}
	})

	t.Run("waits through nonzero to zero", func(t *testing.T) {
		t.Cleanup(link.Stop)
		link.Start("gate-child")
		path, err := link.Path("gate-child")
		if err != nil {
			t.Fatalf("parentLinkPath: %v", err)
		}
		conn, err := net.Dial("unix", path)
		if err != nil {
			t.Fatalf("dial the link: %v", err)
		}
		defer conn.Close()
		if _, err := conn.Write([]byte(`{"hello":{"session":"child-1"}}` + "\n")); err != nil {
			t.Fatalf("hello: %v", err)
		}
		// answers 2, then 1, then 0 — the count draining while the parent waits
		var asked atomic.Int32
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
				running := 3 - int(n) // 2, 1, 0, then 0 forever
				if running < 0 {
					running = 0
				}
				out, _ := json.Marshal(map[string]any{"id": req["id"], "ok": true, "data": map[string]any{"running": running}})
				_, _ = conn.Write(append(out, '\n'))
			}
		}()
		// the hello registers asynchronously: ask until the child answers, then let the wait drain the count
		deadline := time.Now().Add(2 * time.Second)
		for {
			if _, err := link.SendToChild("child-1", map[string]any{"op": "bg-tasks"}); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the child never registered: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		waitForChildBackgroundTasks("child-1", nil)
		if n := asked.Load(); n < 3 {
			t.Errorf("the wait returned after %d queries, want at least 3 (2, 1, 0)", n)
		}
	})

	t.Run("a stopped run escapes the wait", func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		start := time.Now()
		waitForChildBackgroundTasks("child-1", done)
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Errorf("a closed done channel must escape the wait, waited %s", elapsed)
		}
	})
}
