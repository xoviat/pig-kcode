// The parent link's socket path (link.go): bounded by construction, and never silently down. The platform's sun_path
// limit — 103 usable bytes on macOS, 107 on Linux and Windows — makes a name built from the raw session id fail on
// long ids ($TMPDIR 49 + a uuidv7 is 106 bytes and the bind never comes up), and startSessionLink used to drop that
// bind error, so every steer silently became a queued turn. These tests pin the length budget against long ids and
// deep temp directories, that both ends derive the same path, and that a link failure reaches the caller.

package link

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// setTempDir points every platform's temp lookup at dir: os.TempDir reads TMPDIR on Unix, TMP/TEMP on Windows.
func setTempDir(t *testing.T, dir string) {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
}

// padTemp builds a temp directory about want bytes long inside the real one — a sandbox only allows sockets inside its
// own temp tree, so the fake has to live there (the fake's own length is what the budget is tested against).
func padTemp(t *testing.T, want int) string {
	t.Helper()
	dir := filepath.Clean(os.TempDir())
	for len(dir)+1 < want {
		step := want - len(dir) - 1
		if step > 24 {
			step = 24
		}
		dir = filepath.Join(dir, strings.Repeat("d", step))
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("building the padded temp directory: %v", err)
	}
	return dir
}

// shortTempDir is a temp directory whose path stays short enough to name a socket in: t.TempDir() embeds the test's
// own (long) name, and on macOS $TMPDIR is already ~47 bytes, so under the 103-byte darwin budget the directory itself
// leaves no room and parentLinkPath refuses before the check under test ever runs.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "lk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// TestParentLinkPathFitsTheSocketLimit: long session ids under temp directories shaped like the environments that broke
// it (macOS $TMPDIR at 49 bytes, the Windows sandbox's redirected temp at 95) — every path fits the platform limit and
// actually binds; a directory too deep to name a socket in says so instead of failing blind.
func TestParentLinkPathFitsTheSocketLimit(t *testing.T) {
	ids := map[string]string{
		"short":     "sess-1",
		"uuidv7":    "0193b2c4-7f11-7a2b-9c3d-8e6f5a4b2c1d",
		"very long": strings.Repeat("session-", 25), // 200 bytes: the id never sets the path's length
	}
	for _, want := range []int{49, 95} {
		t.Run(fmt.Sprintf("temp-%d", want), func(t *testing.T) {
			dir := padTemp(t, want)
			setTempDir(t, dir)
			linkDir := parentLinkDir()
			room := linkPathLimit() - len(linkDir) - 1
			for name, id := range ids {
				t.Run(name, func(t *testing.T) {
					path, err := Path(id)
					if room < 1+minLinkHashHex {
						// deeper than any socket name fits: the failure is explicit, never a blind bind miss
						if err == nil || !strings.Contains(err.Error(), "too deep") {
							t.Fatalf("a %d-byte temp directory should refuse a socket path, got %q, %v", len(dir), path, err)
						}
						return
					}
					if err != nil {
						t.Fatalf("parentLinkPath: %v", err)
					}
					if len(path) > linkPathLimit() {
						t.Fatalf("path is %d bytes, over the %d-byte limit: %q", len(path), linkPathLimit(), path)
					}
					l, err := listenParentLink(id)
					if err != nil {
						t.Fatalf("listen at a %d-byte path: %v", len(path), err)
					}
					l.close()
				})
			}
		})
	}
}

// TestParentLinkPathIsTheSameAtBothEnds: the parent and the child derive the path independently from the session id,
// so the two derivations must agree — and different sessions must never share a socket.
func TestParentLinkPathIsTheSameAtBothEnds(t *testing.T) {
	id := "0193b2c4-7f11-7a2b-9c3d-8e6f5a4b2c1d"
	first, err := Path(id)
	if err != nil {
		t.Fatalf("parentLinkPath: %v", err)
	}
	again, err := Path(id)
	if err != nil {
		t.Fatalf("parentLinkPath: %v", err)
	}
	if first != again {
		t.Fatalf("the two ends derive different paths: %q vs %q", first, again)
	}
	other, err := Path(id + "-b")
	if err != nil {
		t.Fatalf("parentLinkPath: %v", err)
	}
	if first == other {
		t.Fatalf("two sessions share the socket path %q", first)
	}
	if !strings.HasPrefix(first, parentLinkDir()) {
		t.Fatalf("the socket does not live under the parent link directory: %q (dir %q)", first, parentLinkDir())
	}
}

// TestSessionLinkFailuresAreReported: the bind error used to be dropped at startSessionLink, leaving only the bare
// "no parent link" long after the fact. Whatever kills the link, the caller hears the reason.
func TestSessionLinkFailuresAreReported(t *testing.T) {
	t.Cleanup(Stop)
	t.Run("no session id", func(t *testing.T) {
		Start("")
		_, err := SendToChild("child-1", map[string]any{"op": "ping"})
		if err == nil || !strings.Contains(err.Error(), "session id") {
			t.Fatalf("the link failure never reached the caller: %v", err)
		}
	})
	t.Run("temp too deep", func(t *testing.T) {
		setTempDir(t, padTemp(t, linkPathLimit()))
		Start("sess-1")
		_, err := SendToChild("child-1", map[string]any{"op": "ping"})
		if err == nil || !strings.Contains(err.Error(), "too deep") {
			t.Fatalf("the link failure never reached the caller: %v", err)
		}
	})
}

func TestParentLinkDirVerification(t *testing.T) {
	if filepath.Separator == '\\' {
		t.Skip("Unix permission and symlink directory checks")
	}
	t.Run("prefers XDG_RUNTIME_DIR when set", func(t *testing.T) {
		rt := shortTempDir(t)
		if err := os.Chmod(rt, 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("XDG_RUNTIME_DIR", rt)
		p, err := Path("sess-xdg")
		if err != nil {
			t.Fatalf("parentLinkPath: %v", err)
		}
		if filepath.Dir(p) != filepath.Clean(rt) {
			t.Fatalf("got dir %q, want %q", filepath.Dir(p), filepath.Clean(rt))
		}
		l, err := listenParentLink("sess-xdg")
		if err != nil {
			t.Fatalf("listenParentLink: %v", err)
		}
		l.close()
	})
	t.Run("refuses group or world accessible dir", func(t *testing.T) {
		rt := shortTempDir(t)
		if err := os.Chmod(rt, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("XDG_RUNTIME_DIR", rt)
		if _, err := listenParentLink("sess-unsafe"); err == nil || !strings.Contains(err.Error(), "unsafe mode") {
			t.Fatalf("expected unsafe mode error, got %v", err)
		}
		if err := ensureParentLinkDir(rt, false); err == nil || !strings.Contains(err.Error(), "unsafe mode") {
			t.Fatalf("expected dialer check to refuse unsafe mode, got %v", err)
		}
	})
	t.Run("refuses symlink dir", func(t *testing.T) {
		base := shortTempDir(t)
		target := filepath.Join(base, "real")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		sym := filepath.Join(base, "link")
		if err := os.Symlink(target, sym); err != nil {
			t.Fatal(err)
		}
		t.Setenv("XDG_RUNTIME_DIR", sym)
		if _, err := listenParentLink("sess-sym"); err == nil || !strings.Contains(err.Error(), "not a real directory") {
			t.Fatalf("expected symlink refusal, got %v", err)
		}
	})
}

// TestOpDropsADesyncedChild: a line that is not a reply leaves the op channel holding a stale answer the next request
// would read as its own, so op closes the connection and forgets it — the child answers "no link to that child" until
// a later hello replaces it, and no later op reads the desynced stream.
func TestOpDropsADesyncedChild(t *testing.T) {
	t.Cleanup(Stop)
	Start("link-desync")
	path, err := Path("link-desync")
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
	// a child that answers every request with a line that is not a reply
	rd := bufio.NewReader(conn)
	go func() {
		for {
			if _, err := rd.ReadBytes('\n'); err != nil {
				return
			}
			_, _ = conn.Write([]byte("not a reply\n"))
		}
	}()

	// the first op the registered child answers desyncs the channel, and the caller hears why
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, err = SendToChild("child-1", map[string]any{"op": "ping"})
		if err != nil && strings.Contains(err.Error(), "malformed") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the desynced reply never reached the caller: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := SendToChild("child-1", map[string]any{"op": "ping"}); err == nil || !strings.Contains(err.Error(), "no link to that child") {
		t.Fatalf("the desynced child was not dropped: %v", err)
	}
}

// TestOpCarriesTheChildsAnswer: an operation answers with data — the `bg-tasks` query's read path (childtasks.go).
// The child's reply rides the link back to the caller intact, so the parent can gate the completion notification on
// what the child actually reports.
func TestOpCarriesTheChildsAnswer(t *testing.T) {
	t.Cleanup(Stop)
	Start("link-data")
	path, err := Path("link-data")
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
	answered := make(chan struct{})
	go func() {
		rd := bufio.NewReader(conn)
		line, err := rd.ReadBytes('\n')
		if err != nil {
			return
		}
		var req map[string]any
		if json.Unmarshal(line, &req) != nil {
			return
		}
		out, _ := json.Marshal(map[string]any{"id": req["id"], "ok": true, "data": map[string]any{"running": 2}})
		_, _ = conn.Write(append(out, '\n'))
		close(answered)
	}()
	// the hello registers asynchronously: the first attempts hear "no link to that child" and write nothing, so the
	// responder only ever sees the attempt that got through
	deadline := time.Now().Add(2 * time.Second)
	var data any
	for {
		data, err = SendToChild("child-1", map[string]any{"op": "bg-tasks"})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the query never reached the child: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	<-answered
	m, _ := data.(map[string]any)
	running, _ := m["running"].(float64)
	if int(running) != 2 {
		t.Errorf("the child's answer: got %v running, want 2 (%v)", running, data)
	}
}

// TestEmitDoesNotDisconnectPersistentShell: Emit bounds only the write. A
// read deadline on the shell's persistent connection makes the concurrent
// reader time out linkAckTimeout after any Emit and forget the shell.
func TestEmitDoesNotDisconnectPersistentShell(t *testing.T) {
	t.Cleanup(Stop)
	if err := Start("link-emit-persistent"); err != nil {
		t.Fatal(err)
	}
	path, err := Path("link-emit-persistent")
	if err != nil {
		t.Fatalf("parentLinkPath: %v", err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("dial the link: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(`{"hello":{"session":"shell-1","role":"shell"}}` + "\n")); err != nil {
		t.Fatalf("hello: %v", err)
	}

	disconnected := make(chan struct{}, 1)
	off := On(ShellDisconnectedChannel, func(any) {
		select {
		case disconnected <- struct{}{}:
		default:
		}
	})
	defer off()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := Emit("test:event", map[string]any{"n": 1}); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the shell never registered on the link: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case <-disconnected:
		t.Fatal("Emit disconnected the persistent shell connection before the deadline")
	case <-time.After(linkAckTimeout + 250*time.Millisecond):
	}
	select {
	case <-disconnected:
		t.Fatal("link:shell.disconnected fired after Emit's write deadline")
	default:
	}
	if err := Emit("test:event", map[string]any{"n": 2}); err != nil {
		t.Fatalf("the persistent shell connection was forgotten after Emit: %v", err)
	}
}

func TestRequestConnectionDoesNotReplaceChildOperations(t *testing.T) {
	t.Cleanup(Stop)
	if err := Start("link-two-directions"); err != nil {
		t.Fatal(err)
	}
	path, _ := Path("link-two-directions")
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte(`{"hello":{"session":"child-1"}}` + "\n"))
	time.Sleep(20 * time.Millisecond)

	off := OnOperation("parent-request", func(child string, request map[string]any) (any, error) {
		return map[string]any{"child": child}, nil
	})
	defer off()
	data, err := RequestParent("link-two-directions", "child-1", "parent-request", nil, time.Second)
	if err != nil {
		t.Fatalf("parent request: %v", err)
	}
	if data.(map[string]any)["child"] != "child-1" {
		t.Fatalf("parent request answer: %v", data)
	}

	go func() {
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			return
		}
		var req map[string]any
		if json.Unmarshal(line, &req) != nil {
			return
		}
		out, _ := json.Marshal(map[string]any{"id": req["id"], "ok": true, "data": "still connected"})
		_, _ = conn.Write(append(out, '\n'))
	}()
	answer, err := SendToChild("child-1", map[string]any{"op": "bg-tasks"})
	if err != nil || answer != "still connected" {
		t.Fatalf("normal child operation after parent request = (%v, %v)", answer, err)
	}
}
