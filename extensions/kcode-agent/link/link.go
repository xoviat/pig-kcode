package link

// The Package's persistent local link: ONE AF_UNIX server per session, in the agent extension (this Package's Go
// half), and two kinds of peers that dial it and keep their connection open —
//
//   - a child kcode-agent process (a subagent child, PIG_PARENT_SESSION naming the parent): it answers operations
//     (`bg-tasks`, the completion gate's query) and the parent sends them with SendToChild;
//   - the session's peer kcode-shell (this Package's Rust half): it carries every event the two extensions used to
//     trade over pi.events — the permission mode, the escalation asks, the shell's task status — as
//     {"event":{channel,data}} lines in both directions (On dispatches what arrives, Emit pushes to the shell).
//
// One server, both peers, both connections persistent: a connection is opened once and read for as long as the
// session lives, so a status flip or an ask costs one line write with no dial, no handshake and no setup on either
// side. A running child is steered over its own RPC channel instead (rpc.go), so steer is not an operation of this
// link.
//
// Wire: one JSON object per line. Every peer opens with
// {"hello":{"session":"<its session id>","role":"shell"?}} — the shell's role marks the connection Emit targets.
// Afterwards a peer sends events ({"event":{"channel":"<name>","data":...}}, dispatched to On, no reply) and an
// operation is {"id":N,"op":"<name>","..."} answered {"id":N,"ok":true} or {"id":N,"ok":false,"error":"..."}; an
// operation that answers with something carries it as {"id":N,"ok":true,"data":...} — the `bg-tasks` query the
// completion gate runs reads the child's answer off it. The server sends operations to children the same way.

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// linkAckTimeout is how long a request waits for the child's reply (the original waits 3s for its runner's ack).
const linkAckTimeout = 3 * time.Second

// ShellDisconnectedChannel is a local, event-driven notification emitted when
// the shell's persistent connection closes. It lets status subscribers release
// busy holds without liveness polling.
const ShellDisconnectedChannel = "link:shell.disconnected"

// Path is the agreed location of a session's link: an AF_UNIX socket under the temp directory (Go's "unix" network
// is OS-native on Unix and on Windows 10+), named by a salted hash of the session id so the path fits the
// platform's sun_path limit however long the id is. A name built from the id does not: $TMPDIR (49 bytes) plus a
// uuidv7 is 106 bytes on macOS, which allows 103 — the bind fails, no link comes up, and every ask silently queues.
// Length is bounded by construction instead; both ends derive the same path from the session id alone (the shell's
// Rust port of this function must produce the same bytes).
func Path(sessionID string) (string, error) {
	if sessionID == "" {
		return "", errors.New("a parent link socket needs a session id")
	}
	dir := parentLinkDir()
	digest := sha256.Sum256([]byte(linkSocketSalt + sessionID))
	hash := hex.EncodeToString(digest[:])
	name := "p" + hash[:16] + ".sock" // the readable form (22 bytes) while there is room for it
	if room := linkPathLimit() - len(dir) - 1; len(name) > room {
		if room < 1+minLinkHashHex {
			return "", fmt.Errorf("the temp directory %q leaves %d of the %d socket path bytes: too deep for a parent link", dir, room, linkPathLimit())
		}
		name = "p" + hash[:room-1]
	}
	return filepath.Join(dir, name), nil
}

// linkSocketSalt domain-separates this plugin's socket names: the name is a hash truncated to fit the path budget, so
// without a constant salt another tool that derives a socket path from the same session id could land on our path (or
// we on theirs) whenever either side has to shorten its hash.
const linkSocketSalt = "pi-subagents:parent-link:v1\x00"

// minLinkHashHex is the shortest hashed name a shrink may fall back to: 8 hex characters (32 bits) of the session id,
// far more than concurrent sessions on one machine can collide on.
const minLinkHashHex = 8

// linkPathLimit is the platform's usable AF_UNIX socket pathname (sun_path without its terminating NUL): 104 bytes on
// macOS (103 usable), 108 on Linux and Windows — on Windows bind fails with "invalid argument" at 108, measured.
func linkPathLimit() int {
	if runtime.GOOS == "darwin" {
		return 103
	}
	return 107
}

// linkConn is one connected peer: its socket and its reader, one request at a time.
type linkConn struct {
	mu      sync.Mutex
	conn    net.Conn
	rd      *bufio.Reader
	session string
	next    int
}

// parentLink is a session's end of the link: the listener, the children it delegates, and the shell peer every Emit
// targets.
type parentLink struct {
	mu         sync.Mutex
	ln         net.Listener
	path       string
	conns      map[string]*linkConn   // parent→child operation connections, by child session id
	requests   map[*linkConn]struct{} // independent child→parent request connections
	shell      *linkConn              // the kcode-shell peer (role "shell")
	policySubs map[string]*linkConn   // child agents subscribed to parent policy pushes, by child session id
}

// listenParentLink starts the session's link at the agreed path.
func listenParentLink(sessionID string) (*parentLink, error) {
	path, err := Path(sessionID)
	if err != nil {
		return nil, err
	}
	if err := ensureParentLinkDir(filepath.Dir(path), true); err != nil {
		return nil, err
	}
	os.Remove(path) // a stale socket of a crashed session with the same id
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("the parent link cannot listen at %s: %w", path, err)
	}
	_ = os.Chmod(path, 0o600) // the link is this user's
	l := &parentLink{ln: ln, path: path, conns: map[string]*linkConn{}, requests: map[*linkConn]struct{}{}, policySubs: map[string]*linkConn{}}
	go l.accept(ln)
	return l, nil
}

func (l *parentLink) close() {
	l.mu.Lock()
	ln := l.ln
	conns := l.conns
	requests := l.requests
	policySubs := l.policySubs
	shell := l.shell
	l.ln, l.conns, l.requests, l.policySubs, l.shell = nil, map[string]*linkConn{}, map[*linkConn]struct{}{}, map[string]*linkConn{}, nil
	l.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	os.Remove(l.path)
	for _, c := range conns {
		_ = c.conn.Close()
	}
	for c := range requests {
		_ = c.conn.Close()
	}
	for _, c := range policySubs {
		_ = c.conn.Close()
	}
	if shell != nil {
		_ = shell.conn.Close()
	}
}

// accept serves incoming connections on ln. The listener is passed in rather than read from the struct: close nils
// l.ln under the mutex, and the loop must not race it into a nil dereference.
func (l *parentLink) accept(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go l.first(conn)
	}
}

// first reads the peer's opening line and serves what it names: a hello registers the connection — the shell's role
// marks the connection every Emit targets — and from then on the connection is served for as long as it lives.
// Anything else is not this protocol.
func (l *parentLink) first(conn net.Conn) {
	rd := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, err := rd.ReadBytes('\n')
	if err != nil {
		conn.Close()
		return
	}
	var open struct {
		Hello *struct {
			Session string `json:"session"`
			Role    string `json:"role"`
		} `json:"hello"`
	}
	if json.Unmarshal(line, &open) != nil {
		conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	if open.Hello == nil || open.Hello.Session == "" {
		conn.Close()
		return
	}
	c := l.hello(conn, rd, open.Hello.Session, open.Hello.Role)
	// A shell connection carries events. A request connection carries
	// child→parent operations (including permission forwarding and policy
	// fetches). The normal child connection carries replies to parent→child
	// operations, so a second reader on that stream would steal replies from
	// op(). A policy connection is one-way parent→child events; its reader only
	// waits for the connection to close so a dead subscriber is forgotten.
	switch open.Hello.Role {
	case "shell", "request":
		l.serve(c)
	case "policy":
		l.watchPolicy(c)
	}
}

// hello registers the connection, replacing an earlier one for the same peer (a reconnect replaces its own). The
// shell's role parks the connection as the Emit target instead of among the children.
func (l *parentLink) hello(conn net.Conn, rd *bufio.Reader, session, role string) *linkConn {
	c := &linkConn{conn: conn, rd: rd, session: session}
	l.mu.Lock()
	if role == "request" {
		// A permission request names the same child as its normal operation
		// connection, but must never replace or close that connection.
		l.requests[c] = struct{}{}
		l.mu.Unlock()
		return c
	}
	if role == "shell" {
		old := l.shell
		l.shell = c
		l.mu.Unlock()
		if old != nil {
			_ = old.conn.Close() // a reconnecting shell replaces its own connection
		}
		return c
	}
	if role == "policy" {
		old := l.policySubs[session]
		l.policySubs[session] = c
		l.mu.Unlock()
		if old != nil {
			_ = old.conn.Close() // a reconnecting child replaces its subscription
		}
		return c
	}
	if old := l.conns[session]; old != nil {
		_ = old.conn.Close() // a later turn of the same child replaces its link
	}
	l.conns[session] = c
	l.mu.Unlock()
	return c
}

// serve is one peer's read loop: an event dispatches to the channel's On
// handlers, and an operation dispatches to its registered server handler.
// Each connection has its own goroutine, so a prompt on a child request
// connection cannot block shell status traffic.
func (l *parentLink) serve(c *linkConn) {
	for {
		line, err := c.rd.ReadBytes('\n')
		if err != nil {
			l.forget(c)
			return
		}
		var msg map[string]any
		if json.Unmarshal(line, &msg) != nil {
			l.forget(c)
			return
		}
		if event, _ := msg["event"].(map[string]any); event != nil {
			channel, _ := event["channel"].(string)
			if channel != "" {
				dispatch(channel, event["data"])
				continue
			}
		}
		op, _ := msg["op"].(string)
		id, hasID := msg["id"].(float64)
		if op != "" && hasID {
			data, err := dispatchOperation(c.session, op, msg)
			reply := map[string]any{"id": id, "ok": err == nil}
			if err != nil {
				reply["error"] = err.Error()
			} else if data != nil {
				reply["data"] = data
			}
			out, _ := json.Marshal(reply)
			c.mu.Lock()
			_ = c.conn.SetWriteDeadline(time.Now().Add(linkAckTimeout))
			_, _ = c.conn.Write(append(out, '\n'))
			c.mu.Unlock()
		}
	}
}

// policyReadyChannel is the parent→child handshake confirming a policy
// subscription is registered before the child fetches its first snapshot.
const policyReadyChannel = "link:policy.ready"

// watchPolicy confirms the subscription, then parks the connection until it
// closes. Subscribers send nothing; reading detects a disconnect
// event-driven (no polling).
func (l *parentLink) watchPolicy(c *linkConn) {
	ready, _ := json.Marshal(map[string]any{"event": map[string]any{"channel": policyReadyChannel, "data": map[string]any{}}})
	c.mu.Lock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(linkAckTimeout))
	_, err := c.conn.Write(append(ready, '\n'))
	_ = c.conn.SetWriteDeadline(time.Time{})
	c.mu.Unlock()
	if err != nil {
		l.forget(c)
		return
	}
	for {
		if _, err := c.rd.ReadBytes('\n'); err != nil {
			l.forget(c)
			return
		}
	}
}

// forget closes a connection that went away and clears the slot it held — the shell's, a child's, or a policy
// subscriber's — but only when it is still the one in that slot (a reconnect already replaced it).
func (l *parentLink) forget(c *linkConn) {
	l.mu.Lock()
	shellDisconnected := l.shell == c
	if shellDisconnected {
		l.shell = nil
	}
	for session, held := range l.conns {
		if held == c {
			delete(l.conns, session)
		}
	}
	for session, held := range l.policySubs {
		if held == c {
			delete(l.policySubs, session)
		}
	}
	delete(l.requests, c)
	l.mu.Unlock()
	_ = c.conn.Close()
	if shellDisconnected {
		dispatch(ShellDisconnectedChannel, map[string]any{"session": c.session})
	}
}

// op sends one operation to the named child and waits for its reply: the reply's `data` (nil when the operation
// answers with none) comes back to the caller. A write that fails, a reply that never comes
// (the ack timeout) and a line that is not a reply all leave this end holding a stream the next request cannot read
// its own answer off — so the connection is closed and forgotten, and the child is "no link to that child" until a
// later hello replaces it. A refusal (a well-formed {"ok":false}) is an answer, not a failure: the channel is still
// in step and stays.
func (l *parentLink) op(session string, request map[string]any, timeout time.Duration) (any, error) {
	l.mu.Lock()
	c := l.conns[session]
	l.mu.Unlock()
	if c == nil {
		return nil, errors.New("no link to that child")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	request["id"] = c.next
	line, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	_ = c.conn.SetDeadline(time.Now().Add(timeout))
	if _, err := c.conn.Write(append(line, '\n')); err != nil {
		l.drop(session, c)
		return nil, err
	}
	reply, err := c.rd.ReadBytes('\n')
	if err != nil {
		l.drop(session, c)
		return nil, err
	}
	var r struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
		Data  any    `json:"data"`
	}
	if json.Unmarshal(reply, &r) != nil {
		l.drop(session, c)
		return nil, errors.New("a malformed reply came back on the link")
	}
	if !r.OK {
		if r.Error != "" {
			return nil, errors.New(r.Error)
		}
		return nil, errors.New("the child refused the operation")
	}
	return r.Data, nil
}

// cancelChild closes a child's operation connection, waking any pending
// request. It is used when the run waiting on that request is cancelled.
func (l *parentLink) cancelChild(session string) {
	l.mu.Lock()
	c := l.conns[session]
	l.mu.Unlock()
	if c != nil {
		l.drop(session, c)
	}
}

// drop closes a connection that can no longer be read in step and forgets it, when it is still the session's: a later
// hello may already have replaced it, and that one stays. The caller holds c.mu, so a concurrent op on the same child
// waits and then finds no link — which is the truth, rather than a stream whose replies have shifted by one.
func (l *parentLink) drop(session string, c *linkConn) {
	l.mu.Lock()
	if l.conns[session] == c {
		delete(l.conns, session)
	}
	l.mu.Unlock()
	_ = c.conn.Close()
}

// ServeAsChild dials the parent session's link and serves its operations until either end goes away. apply performs
// one operation and returns the data to answer with (nil when the operation answers with nothing); a child with no
// reachable parent link simply has none (the completion gate treats an unreachable child as finished).
func ServeAsChild(parentSession, ownSession string, apply func(op string, request map[string]any) (any, error)) {
	path, err := Path(parentSession)
	if err != nil {
		return // a child with no reachable parent link simply has none
	}
	if err := ensureParentLinkDir(filepath.Dir(path), false); err != nil {
		return // refuse to dial a socket outside a verified per-user 0700 directory
	}
	// The parent starts its listener before it launches the child, so a
	// failed dial is a real transport failure, not a reason to poll.
	conn, err := net.DialTimeout("unix", path, linkAckTimeout)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(linkAckTimeout))
	hello, _ := json.Marshal(map[string]any{"hello": map[string]any{"session": ownSession}})
	if _, err := conn.Write(append(hello, '\n')); err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})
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
		id, _ := req["id"].(float64)
		op, _ := req["op"].(string)
		reply := map[string]any{"id": id}
		data, err := apply(op, req)
		if err != nil {
			reply["ok"] = false
			reply["error"] = err.Error()
		} else {
			reply["ok"] = true
			if data != nil {
				reply["data"] = data
			}
		}
		out, _ := json.Marshal(reply)
		_ = conn.SetWriteDeadline(time.Now().Add(linkAckTimeout))
		if _, err := conn.Write(append(out, '\n')); err != nil {
			return
		}
	}
}

// RequestParent sends one child→parent operation on a dedicated request
// connection. Keeping this traffic off the parent's bg-tasks connection lets
// that connection retain a single reply reader. Permission forwarding uses
// this path recursively until the session with the UI answers.
func RequestParent(parentSession, ownSession, op string, request map[string]any, timeout time.Duration) (any, error) {
	path, err := Path(parentSession)
	if err != nil {
		return nil, err
	}
	if err := ensureParentLinkDir(filepath.Dir(path), false); err != nil {
		return nil, err
	}
	conn, err := net.DialTimeout("unix", path, linkAckTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	hello, _ := json.Marshal(map[string]any{"hello": map[string]any{"session": ownSession, "role": "request"}})
	if _, err := conn.Write(append(hello, '\n')); err != nil {
		return nil, err
	}
	req := make(map[string]any, len(request)+2)
	for k, v := range request {
		req[k] = v
	}
	req["id"], req["op"] = 1, op
	line, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return nil, err
	}
	reply, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var r struct {
		ID    float64 `json:"id"`
		OK    bool    `json:"ok"`
		Error string  `json:"error"`
		Data  any     `json:"data"`
	}
	if err := json.Unmarshal(reply, &r); err != nil {
		return nil, err
	}
	if r.ID != 1 {
		return nil, errors.New("the parent replied to a different operation")
	}
	if !r.OK {
		if r.Error == "" {
			r.Error = "the parent refused the operation"
		}
		return nil, errors.New(r.Error)
	}
	return r.Data, nil
}

// PolicySubscription is one persistent child→parent event connection opened
// with role "policy": the parent pushes policy-update event frames; this side
// dispatches them to the local link.On handlers. It carries no polling loop —
// the reader blocks on the socket and closes when either end goes away.
type PolicySubscription struct {
	conn net.Conn
	once sync.Once
}

// Close closes the subscription connection and lets its reader return.
func (s *PolicySubscription) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() { _ = s.conn.Close() })
}

// SubscribeParentPolicy connects to the parent's link as a policy subscriber.
// Every event frame the parent pushes on this connection dispatches through
// the local link.On registry (channel parentPolicyUpdateChannel). The returned
// subscription stays open until Close or the parent/connection ends.
func SubscribeParentPolicy(parentSession, ownSession string) (*PolicySubscription, error) {
	path, err := Path(parentSession)
	if err != nil {
		return nil, err
	}
	if err := ensureParentLinkDir(filepath.Dir(path), false); err != nil {
		return nil, err
	}
	conn, err := net.DialTimeout("unix", path, linkAckTimeout)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(linkAckTimeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	hello, _ := json.Marshal(map[string]any{"hello": map[string]any{"session": ownSession, "role": "policy"}})
	if _, err := conn.Write(append(hello, '\n')); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	s := &PolicySubscription{conn: conn}
	ready := make(chan error, 1)
	var readyOnce sync.Once
	signalReady := func(err error) {
		readyOnce.Do(func() { ready <- err })
	}
	go func() {
		defer s.Close()
		rd := bufio.NewReader(conn)
		for {
			line, err := rd.ReadBytes('\n')
			if err != nil {
				signalReady(err)
				return
			}
			var frame struct {
				Event *struct {
					Channel string `json:"channel"`
					Data    any    `json:"data"`
				} `json:"event"`
			}
			if json.Unmarshal(line, &frame) != nil || frame.Event == nil || frame.Event.Channel == "" {
				continue
			}
			if frame.Event.Channel == policyReadyChannel {
				signalReady(nil)
				continue
			}
			dispatch(frame.Event.Channel, frame.Event.Data)
		}
	}()
	select {
	case err := <-ready:
		if err != nil {
			s.Close()
			return nil, err
		}
		return s, nil
	case <-time.After(linkAckTimeout):
		s.Close()
		return nil, errors.New("the parent did not confirm the policy subscription")
	}
}

// OperationHandler serves one child→parent operation on this session's link.
type OperationHandler func(childSession string, request map[string]any) (any, error)

type operationSub struct {
	id uint64
	fn OperationHandler
}

var (
	opMu       sync.Mutex
	operations = map[string][]operationSub{}
	nextOpID   uint64
)

// OnOperation registers a server-side operation and returns an idempotent
// unsubscribe function. Multiple handlers for one name run in registration
// order until one succeeds; normally each operation has exactly one owner.
func OnOperation(op string, fn OperationHandler) func() {
	opMu.Lock()
	nextOpID++
	id := nextOpID
	operations[op] = append(operations[op], operationSub{id: id, fn: fn})
	opMu.Unlock()
	return func() {
		opMu.Lock()
		defer opMu.Unlock()
		list := operations[op]
		for i, held := range list {
			if held.id == id {
				operations[op] = append(list[:i], list[i+1:]...)
				return
			}
		}
	}
}

func dispatchOperation(childSession, op string, request map[string]any) (any, error) {
	opMu.Lock()
	list := append([]operationSub(nil), operations[op]...)
	opMu.Unlock()
	if len(list) == 0 {
		return nil, fmt.Errorf("unknown link operation %q", op)
	}
	var last error
	for _, held := range list {
		data, err := held.fn(childSession, request)
		if err == nil {
			return data, nil
		}
		last = err
	}
	return nil, last
}

// server is this process's link: one per session, started at session start by whichever extension gets there first
// (the subagents part and the permission model both call Start with the same session id) and stopped once at
// session shutdown. sessionLinkErr is why it is down, kept so the first caller that needs it says why instead of
// pretending the peer was merely busy.
var (
	serverMu       sync.Mutex
	server         *parentLink
	serverID       string
	sessionLinkErr error
)

// Start opens this session's link server at the agreed path. Idempotent for the same session id — the second
// caller gets the running server — and a different id replaces it. The listen error is recorded for SendToChild
// and returned, so a caller that cares can log it and one that does not simply ignores it.
func Start(sessionID string) error {
	serverMu.Lock()
	defer serverMu.Unlock()
	if server != nil && serverID == sessionID {
		return nil
	}
	l, err := listenParentLink(sessionID)
	old := server
	server, serverID, sessionLinkErr = l, sessionID, err
	if old != nil {
		old.close()
	}
	return err
}

// Stop closes the server and every connection on it (the shell's and the children's). Idempotent: a second stop,
// or one with nothing running, does nothing.
func Stop() {
	serverMu.Lock()
	l := server
	server, serverID, sessionLinkErr = nil, "", nil
	serverMu.Unlock()
	if l != nil {
		l.close()
	}
}

// On subscribes a local handler to the events that arrive on channel (the shell's pushes). It never fails: the
// registry is in-process, so a subscription either lands or the process is already gone. The returned func
// unsubscribes this exact registration; calling it twice is harmless.
func On(channel string, fn func(data any)) func() {
	subMu.Lock()
	nextSubID++
	id := nextSubID
	subs[channel] = append(subs[channel], sub{id: id, fn: fn})
	subMu.Unlock()
	return func() {
		subMu.Lock()
		defer subMu.Unlock()
		list := subs[channel]
		for i, held := range list {
			if held.id == id {
				subs[channel] = append(list[:i], list[i+1:]...)
				return
			}
		}
	}
}

// sub is one subscription: an id, so an unsubscribe removes its own registration exactly even after others came
// and went, and the handler itself.
type sub struct {
	id uint64
	fn func(any)
}

var (
	subMu     sync.Mutex
	subs      = map[string][]sub{}
	nextSubID uint64
)

// dispatch runs every handler bound to channel, in registration order. Handlers are this Package's own and run on
// the shell connection's read goroutine — one at a time, so a dialog opened for an ask holds the next event for as
// long as the dialog is open (the socket buffers it).
func dispatch(channel string, data any) {
	subMu.Lock()
	list := append([]sub{}, subs[channel]...)
	subMu.Unlock()
	for _, held := range list {
		held.fn(data)
	}
}

// Emit pushes one event to the shell peer. It fails when the server is not listening or the shell is not connected
// — the shell publishes its snapshots when it connects, and an ask fails
// closed rather than being replayed onto a second connection.
func Emit(channel string, data any) error {
	serverMu.Lock()
	l := server
	err := sessionLinkErr
	serverMu.Unlock()
	if l == nil {
		if err != nil {
			return fmt.Errorf("the link is down: %w", err)
		}
		return errors.New("the link is not listening")
	}
	l.mu.Lock()
	c := l.shell
	l.mu.Unlock()
	if c == nil {
		return errors.New("the shell is not connected to the link")
	}
	line, marshalErr := json.Marshal(map[string]any{"event": map[string]any{"channel": channel, "data": data}})
	if marshalErr != nil {
		return marshalErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(linkAckTimeout))
	_, writeErr := c.conn.Write(append(line, '\n'))
	_ = c.conn.SetWriteDeadline(time.Time{})
	return writeErr
}

// BroadcastToChildSubscribers pushes one event frame to every child agent
// currently subscribed with role "policy" on this session's link. It is
// event-driven: callers invoke it only when the policy actually changes. A
// failed write forgets that subscriber; other subscribers still receive it.
func BroadcastToChildSubscribers(channel string, data any) error {
	serverMu.Lock()
	l, linkErr := server, sessionLinkErr
	serverMu.Unlock()
	if l == nil {
		if linkErr != nil {
			return fmt.Errorf("the link is down: %w", linkErr)
		}
		return errors.New("the link is not listening")
	}
	line, err := json.Marshal(map[string]any{"event": map[string]any{"channel": channel, "data": data}})
	if err != nil {
		return err
	}
	l.mu.Lock()
	subs := make([]*linkConn, 0, len(l.policySubs))
	for _, c := range l.policySubs {
		subs = append(subs, c)
	}
	l.mu.Unlock()
	var firstErr error
	for _, c := range subs {
		c.mu.Lock()
		_ = c.conn.SetWriteDeadline(time.Now().Add(linkAckTimeout))
		_, writeErr := c.conn.Write(append(line, '\n'))
		_ = c.conn.SetWriteDeadline(time.Time{})
		c.mu.Unlock()
		if writeErr != nil {
			l.forget(c)
			if firstErr == nil {
				firstErr = writeErr
			}
		}
	}
	return firstErr
}

// SendToChild runs one operation on a child's link and returns the reply's data (nil when the operation answers with
// none).
func SendToChild(session string, request map[string]any) (any, error) {
	return SendToChildWithTimeout(session, request, linkAckTimeout)
}

// SendToChildWithTimeout is SendToChild with an operation-specific deadline.
// Long waits still have one request and one reply; the deadline is not a poll.
func SendToChildWithTimeout(session string, request map[string]any, timeout time.Duration) (any, error) {
	serverMu.Lock()
	l, linkErr := server, sessionLinkErr
	serverMu.Unlock()
	if l == nil {
		if linkErr != nil {
			return nil, fmt.Errorf("this session has no parent link: %w", linkErr)
		}
		return nil, errors.New("this session has no parent link")
	}
	if session == "" {
		return nil, errors.New("the child names no session")
	}
	return l.op(session, request, timeout)
}

// CancelChild wakes a pending operation by closing its child connection.
func CancelChild(session string) {
	serverMu.Lock()
	l := server
	serverMu.Unlock()
	if l != nil {
		l.cancelChild(session)
	}
}
