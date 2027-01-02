//! The shell's side of the Package's persistent link: kcode-shell is the
//! CLIENT, the session's kcode-agent (the Go half) is the SERVER, and the
//! connection is opened once and kept for the whole session — one peer
//! dialing one server, no dial and no handshake on any message after the
//! first.
//!
//! Everything the two extensions used to trade over `pi.events` rides this
//! connection as one JSON line per event, in both directions:
//!
//! - **we emit** ([`emit`]): `agent:permission.request`, `agent:permission.ask`,
//!   and this session's `kcode-shell:status` pushes;
//! - **we receive** (the reader loop): `agent:permission` (the mode),
//!   `agent:permission.answer` (a verdict), and `kcode-shell:status.request`
//!   — dispatched to the handlers [`on`] registered.
//!
//! The endpoint is derived, never passed: [`path`] is a byte-for-byte port
//! of the Go link's `Path` (salted sha256 of the session id under the same
//! per-user directory, the same shrink to fit the platform's `sun_path`),
//! so both ends compute the same socket from the session id alone. AF_UNIX
//! on every platform — `std`'s UnixStream on Unix, the `uds_windows`
//! crate's lookalike over winsock `AF_UNIX` on Windows (the same
//! maintainer-directed `net.Listen("unix")` shape the Go link takes).
//!
//! Failure is what the old bus was: a shell whose agent is not there (or
//! not up yet) cannot emit and never receives — the mode falls back to
//! this session's `sandbox.json` default and an ask fails closed through
//! its own path. A single generation-scoped supervisor owns dialing:
//! 750ms after start, then every 15s while disconnected; it sleeps on a
//! condition variable while connected. Emits fail fast while disconnected
//! and never dial.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[cfg(unix)]
use std::os::unix::net::UnixStream;
#[cfg(windows)]
use uds_windows::UnixStream;

/// One frame's read budget (the engine's link used the same bound).
const MAX_LINE_BYTES: usize = 256 * 1024;
/// Bound connection establishment and every socket write. A peer that stops
/// reading must never wedge a shell tool or its status emitter.
const IO_TIMEOUT: Duration = Duration::from_secs(3);
/// The first dial runs this long after [`start`], giving the agent's server a
/// moment to bind without a tight startup race.
const FIRST_CONNECT_DELAY: Duration = Duration::from_millis(750);
/// Failed dials retry at this interval, and a later disconnect resumes the
/// same schedule. While connected the supervisor sleeps on the condvar.
const RECONNECT_DELAY: Duration = Duration::from_secs(15);

/// The Go link's `linkSocketSalt`, byte-identical: both ends hash
/// `salt + session_id`, so the derivation cannot drift.
const SALT: &str = "pi-subagents:parent-link:v1\0";

/// The Go link's `minLinkHashHex`: a shrink may land on `p` + 8 hex chars.
const MIN_HASHED_HEX: usize = 8;

static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);

/// The small transport surface the supervisor needs. Production uses
/// [`Stream`]; the supervisor tests substitute an in-memory stand-in so the
/// schedule is deterministic on every platform.
trait LinkStream: Send + Sized + 'static {
    fn write_line(&mut self, line: &str) -> io::Result<()>;
    fn read_line(&mut self) -> io::Result<String>;
    fn shutdown(&self) -> io::Result<()>;
}

impl LinkStream for Stream {
    fn write_line(&mut self, line: &str) -> io::Result<()> {
        Stream::write_line(self, line)
    }

    fn read_line(&mut self) -> io::Result<String> {
        Stream::read_line(self)
    }

    fn shutdown(&self) -> io::Result<()> {
        Stream::shutdown(self)
    }
}

struct Connection<T: LinkStream> {
    id: u64,
    stream: T,
}

type Dial<T> = Arc<dyn Fn(&str) -> io::Result<(T, T)> + Send + Sync>;
type Connected = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Copy)]
struct Timing {
    first_delay: Duration,
    retry_delay: Duration,
}

struct State<T: LinkStream> {
    generation: u64,
    connection: Option<Connection<T>>,
}

/// The link's shared state and one supervisor per current generation. The
/// supervisor dials and waits outside the state lock (the condvar releases it
/// while sleeping); emit holds the lock for its bounded write so concurrent
/// writes stay serialized. The condvar interrupts a waiting supervisor on
/// stop or session replacement.
struct Shared<T: LinkStream> {
    state: Mutex<State<T>>,
    changed: Condvar,
    timing: Timing,
    dial: Dial<T>,
    connected: Connected,
    handlers: Arc<Mutex<Handlers>>,
}

type Handler = Arc<dyn Fn(&Value) + Send + Sync>;
type Handlers = HashMap<String, Vec<(u64, Handler)>>;
type ConnectedHook = Arc<dyn Fn() + Send + Sync>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl<T: LinkStream> Shared<T> {
    #[cfg(test)]
    fn new(timing: Timing, dial: Dial<T>, connected: Connected) -> Self {
        Self::with_handlers(
            timing,
            dial,
            connected,
            Arc::new(Mutex::new(HashMap::new())),
        )
    }

    fn with_handlers(
        timing: Timing,
        dial: Dial<T>,
        connected: Connected,
        handlers: Arc<Mutex<Handlers>>,
    ) -> Self {
        Shared {
            state: Mutex::new(State {
                generation: 0,
                connection: None,
            }),
            changed: Condvar::new(),
            timing,
            dial,
            connected,
            handlers,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        lock(&self.state)
    }

    fn current_generation(&self) -> u64 {
        self.lock().generation
    }

    /// Start one supervisor for this generation and wake any previous one.
    fn start(self: &Arc<Self>, session_id: String) {
        let (my, old) = {
            let mut state = self.lock();
            state.generation += 1;
            let my = state.generation;
            let old = state.connection.take();
            self.changed.notify_all();
            (my, old)
        };
        if let Some(old) = old {
            let _ = old.stream.shutdown();
        }
        if session_id.is_empty() {
            crate::bg::dbg::trace(json!({"phase": "link_start_without_session"}));
            return;
        }
        let link = Arc::clone(self);
        std::thread::spawn(move || link.supervise(my, session_id));
    }

    /// Close the connection, supersede its reader and interrupt the supervisor.
    fn stop(&self) {
        let old = {
            let mut state = self.lock();
            state.generation += 1;
            let old = state.connection.take();
            self.changed.notify_all();
            old
        };
        if let Some(old) = old {
            let _ = old.stream.shutdown();
        }
    }

    /// Wait for `delay` unless the generation changes first. The condvar
    /// releases the state lock while sleeping.
    fn wait_delay<'a>(
        &self,
        mut guard: MutexGuard<'a, State<T>>,
        my: u64,
        delay: Duration,
    ) -> Option<MutexGuard<'a, State<T>>> {
        let deadline = Instant::now() + delay;
        loop {
            if guard.generation != my {
                return None;
            }
            let now = Instant::now();
            if now >= deadline {
                return Some(guard);
            }
            let (next, _) = self
                .changed
                .wait_timeout(guard, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            guard = next;
        }
    }

    /// Sleep on the condvar until the connection drops or the generation is
    /// superseded — no periodic wakeups while connected.
    fn wait_for_disconnect<'a>(
        &self,
        mut guard: MutexGuard<'a, State<T>>,
        my: u64,
    ) -> Option<MutexGuard<'a, State<T>>> {
        loop {
            if guard.generation != my {
                return None;
            }
            if guard.connection.is_none() {
                return Some(guard);
            }
            guard = self.changed.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn supervise(self: Arc<Self>, my: u64, session_id: String) {
        let guard = self.lock();
        let Some(mut guard) = self.wait_delay(guard, my, self.timing.first_delay) else {
            return;
        };
        loop {
            if guard.generation != my {
                return;
            }
            // Never hold the state lock while dialing or sleeping.
            drop(guard);
            let outcome = (self.dial)(&session_id);
            guard = self.lock();
            if guard.generation != my {
                if let Ok((stream, _)) = outcome {
                    let _ = stream.shutdown();
                }
                return;
            }
            match outcome {
                Ok((stream, reader)) => {
                    if guard.connection.is_some() {
                        let _ = stream.shutdown();
                    } else {
                        let id = NEXT_CONNECTION.fetch_add(1, Ordering::SeqCst);
                        guard.connection = Some(Connection { id, stream });
                        drop(guard);
                        let link = Arc::clone(&self);
                        std::thread::spawn(move || link.read_connection(reader, my, id));
                        // Connection establishment is the event that restores both snapshots.
                        (self.connected)();
                        guard = self.lock();
                        if guard.generation != my {
                            return;
                        }
                        // Sleep until this connection drops, then resume the
                        // retry schedule before the next dial.
                        let Some(g) = self.wait_for_disconnect(guard, my) else {
                            return;
                        };
                        guard = g;
                        let Some(g) = self.wait_delay(guard, my, self.timing.retry_delay) else {
                            return;
                        };
                        guard = g;
                        continue;
                    }
                }
                Err(err) => {
                    crate::bg::dbg::trace(
                        json!({"phase": "link_connect_failed", "err": err.to_string()}),
                    );
                }
            }
            let Some(g) = self.wait_delay(guard, my, self.timing.retry_delay) else {
                return;
            };
            guard = g;
        }
    }

    fn read_connection(self: Arc<Self>, mut reader: T, my: u64, id: u64) {
        while self.current_generation() == my {
            match reader.read_line() {
                Ok(line) => {
                    if self.current_generation() != my {
                        break;
                    }
                    dispatch_handlers(&self.handlers, &line);
                }
                Err(_) => break,
            }
        }
        let mut state = self.lock();
        if state.connection.as_ref().is_some_and(|held| held.id == id) {
            state.connection = None;
            self.changed.notify_all();
        }
    }

    /// Push one event to the agent. Fails fast while disconnected; only the
    /// supervisor dials. If the write fails, the event is not replayed (an
    /// approval request must never be duplicated) and the supervisor reconnects
    /// on its schedule.
    fn emit(&self, channel: &str, data: Value) -> io::Result<()> {
        let line = json!({"event": {"channel": channel, "data": data}}).to_string();
        let mut state = self.lock();
        let result = match state.connection.as_mut() {
            Some(connection) => connection.stream.write_line(&line),
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "the agent link is not connected",
                ))
            }
        };
        if result.is_err() {
            if let Some(connection) = state.connection.take() {
                let _ = connection.stream.shutdown();
            }
            self.changed.notify_all();
        }
        result
    }

    fn is_connected(&self) -> bool {
        self.lock().connection.is_some()
    }
}

/// One extension instance's link client: its own connection supervisor,
/// handler registry and connected hooks. Two logical sessions sharing a cell
/// process each own a Link and never dispatch each other's events.
pub struct Link {
    shared: Arc<Shared<Stream>>,
    handlers: Arc<Mutex<Handlers>>,
    next_id: AtomicU64,
    connected_hooks: Arc<Mutex<Vec<ConnectedHook>>>,
}

impl Link {
    pub fn new() -> Self {
        let handlers: Arc<Mutex<Handlers>> = Arc::new(Mutex::new(HashMap::new()));
        let connected_hooks: Arc<Mutex<Vec<ConnectedHook>>> = Arc::new(Mutex::new(Vec::new()));
        let hooks = Arc::clone(&connected_hooks);
        let shared = Arc::new(Shared::with_handlers(
            Timing {
                first_delay: FIRST_CONNECT_DELAY,
                retry_delay: RECONNECT_DELAY,
            },
            Arc::new(dial_session),
            Arc::new(move || {
                let list = lock(&hooks).clone();
                for hook in list {
                    hook();
                }
            }),
            Arc::clone(&handlers),
        ));
        Link {
            shared,
            handlers,
            next_id: AtomicU64::new(1),
            connected_hooks,
        }
    }

    /// Called whenever the supervisor establishes a connection (initial or
    /// reconnect): permission re-requests its snapshot and events publish one.
    pub fn add_connected_hook(&self, hook: ConnectedHook) {
        lock(&self.connected_hooks).push(hook);
    }

    /// Start the client for this session's agent. A lone supervisor owns
    /// dialing: first attempt 750ms from now, retries every 15s while
    /// disconnected, and event-driven reconnection after a later disconnect.
    pub fn start(&self, session_id: String) {
        self.shared.start(session_id);
    }

    /// Close the connection and supersede its reader and supervisor.
    pub fn stop(&self) {
        self.shared.stop();
    }

    /// Subscribe a handler to the events arriving on channel on this link.
    pub fn on(
        &self,
        channel: &str,
        handler: impl Fn(&Value) + Send + Sync + 'static,
    ) -> Box<dyn FnOnce() + Send> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        {
            let mut g = lock(&self.handlers);
            g.entry(channel.to_string())
                .or_default()
                .push((id, Arc::new(handler)));
        }
        let channel = channel.to_string();
        let handlers = Arc::clone(&self.handlers);
        Box::new(move || {
            let mut g = lock(&handlers);
            if let Some(list) = g.get_mut(&channel) {
                list.retain(|(held, _)| *held != id);
            }
        })
    }

    pub fn emit(&self, channel: &str, data: Value) -> io::Result<()> {
        self.shared.emit(channel, data)
    }

    pub fn is_connected(&self) -> bool {
        self.shared.is_connected()
    }

    #[cfg(test)]
    fn dispatch_line(&self, line: &str) {
        dispatch_handlers(&self.handlers, line);
    }
}

impl Default for Link {
    fn default() -> Self {
        Link::new()
    }
}

fn dial_session(session_id: &str) -> io::Result<(Stream, Stream)> {
    let path = path(session_id).map_err(io::Error::other)?;
    check_dial_dir(path.parent().unwrap_or(Path::new(""))).map_err(io::Error::other)?;
    connect(&path, session_id)
}

/// Dial the agent's endpoint and say hello: this session's id with the
/// shell role, which is what makes the server's Emit target this
/// connection.
fn connect(path: &Path, session_id: &str) -> io::Result<(Stream, Stream)> {
    // UnixStream has no connect_timeout. Keep the attempt off the caller's
    // thread and drop a late stream if the deadline wins.
    let (tx, rx) = std::sync::mpsc::channel();
    let address = path.to_path_buf();
    std::thread::spawn(move || {
        let _ = tx.send(Stream::connect(&address));
    });
    let mut main = match rx.recv_timeout(IO_TIMEOUT) {
        Ok(result) => result?,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the agent link did not connect within 3s",
            ));
        }
    };
    main.inner.set_write_timeout(Some(IO_TIMEOUT))?;
    main.write_line(&json!({"hello": {"session": session_id, "role": "shell"}}).to_string())?;
    let reader = main.try_clone()?;
    Ok((main, reader))
}

/// One incoming line: an event dispatches to the channel's handlers;
/// anything else is not this protocol (the agent sends the shell events
/// and nothing else) and is dropped.
fn dispatch_handlers(handlers: &Arc<Mutex<Handlers>>, line: &str) {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return;
    };
    let Some(event) = value.get("event") else {
        return;
    };
    let (Some(channel), Some(data)) = (
        event.get("channel").and_then(Value::as_str),
        event.get("data"),
    ) else {
        return;
    };
    // Clone the handlers OUT from under the lock: a handler may
    // unsubscribe (or emit) and must not deadlock on the registry.
    let handlers = {
        let g = lock(handlers);
        g.get(channel)
            .map(|list| list.iter().map(|(_, f)| f.clone()).collect::<Vec<_>>())
    };
    for handler in handlers.into_iter().flatten() {
        handler(data);
    }
}

/// Lowercase hex, the encoding every hash in this Package uses (the
/// engine's `hex_encode`, whose copy here is private to this crate).
fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// The socket path: a byte-for-byte port of the Go link's `Path` —
/// salted sha256 of the session id, `p<16 hex>.sock` under the per-user
/// directory, shrinking (without the `.sock` suffix, as the Go side does)
/// when the readable name does not fit the platform's `sun_path`.
pub fn path(session_id: &str) -> Result<PathBuf, String> {
    if session_id.is_empty() {
        return Err("a parent link socket needs a session id".to_string());
    }
    let dir = link_dir();
    let dir_str = dir.to_string_lossy();
    let digest = Sha256::digest(format!("{SALT}{session_id}"));
    let hash = hex(&digest);
    let mut name = format!("p{}.sock", &hash[..16]);
    let limit = path_limit();
    let room = limit as i64 - dir_str.len() as i64 - 1;
    if name.len() as i64 > room {
        if room < 1 + MIN_HASHED_HEX as i64 {
            return Err(format!(
                "the temp directory {dir_str:?} leaves {room} of the {limit} socket path bytes: too deep for a parent link"
            ));
        }
        name = format!("p{}", &hash[..room as usize - 1]);
    }
    Ok(dir.join(name))
}

/// The per-user directory the Go link's `parentLinkDir` chooses:
/// `$XDG_RUNTIME_DIR` when set and absolute (already per-user 0700 on
/// systemd Linux), else `<temp>/pig-<uid>` so a shared /tmp cannot let
/// another local user squat the socket path; on non-Unix platforms the
/// per-user temp dir (Windows `%TEMP%`).
fn link_dir() -> PathBuf {
    #[cfg(unix)]
    {
        if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
            let xdg = Path::new(&xdg);
            if xdg.is_absolute() {
                // Go's filepath.Clean: collapse the components.
                return xdg.components().collect();
            }
        }
        // The tail of this cfg block (the windows block is stripped on unix):
        // an expression, not a `return` — clippy's needless_return on the
        // linux leg.
        std::env::temp_dir().join(format!("pig-{}", unsafe { libc::getuid() }))
    }
    #[cfg(windows)]
    {
        std::env::temp_dir()
    }
}

/// The platform's usable AF_UNIX socket pathname (the Go link's
/// `linkPathLimit`): 103 on macOS, 107 on Linux and Windows.
fn path_limit() -> usize {
    if cfg!(target_os = "macos") {
        // Go says "darwin"; Rust says "macos" — same platform, the 103-byte sun_path
        103
    } else {
        107
    }
}

/// The Go dialer's `ensureParentLinkDir(dir, false)`, ported: a squatted
/// path is not this link. Unix verifies a real (not symlinked) directory,
/// user-only mode and our own uid; the Windows side of the Go function
/// checks nothing when it is not creating.
fn check_dial_dir(dir: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        let meta = std::fs::symlink_metadata(dir)
            .map_err(|e| format!("inspecting parent link directory: {e}"))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err("parent link directory is not a real directory".to_string());
        }
        use std::os::unix::fs::MetadataExt;
        let perm = meta.mode() & 0o777;
        if perm & 0o077 != 0 {
            return Err(format!(
                "parent link directory has unsafe mode {perm:04o} (want 0700)"
            ));
        }
        let uid = meta.uid();
        let me = unsafe { libc::getuid() };
        if uid != me {
            return Err(format!(
                "parent link directory is owned by uid {uid}, want {me}"
            ));
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let _ = dir;
        Ok(())
    }
}

/// One connected endpoint: the socket plus the bytes a read pulled past
/// the previous frame's newline (two frames that coalesce in the buffer
/// are read as two — never one frame plus a discarded one).
struct Stream {
    inner: UnixStream,
    pending: Vec<u8>,
}

impl Stream {
    fn connect(path: &Path) -> io::Result<Stream> {
        UnixStream::connect(path).map(|inner| Stream {
            inner,
            pending: Vec::new(),
        })
    }

    /// Clone the socket for the reader: the writer stays in the shared
    /// connection, the pending-frame buffer belongs to whoever reads.
    fn try_clone(&self) -> io::Result<Stream> {
        self.inner.try_clone().map(|inner| Stream {
            inner,
            pending: Vec::new(),
        })
    }

    /// Close both directions — a blocking reader on the clone wakes.
    fn shutdown(&self) -> io::Result<()> {
        self.inner.shutdown(std::net::Shutdown::Both)
    }

    /// Write one `\n`-terminated frame, flushed.
    fn write_line(&mut self, line: &str) -> io::Result<()> {
        self.inner.write_all(line.as_bytes())?;
        self.inner.write_all(b"\n")?;
        self.inner.flush()
    }

    /// Read one `\n`-terminated frame (bounded, `\r` tolerated), retaining
    /// every byte past the newline for the next call.
    fn read_line(&mut self) -> io::Result<String> {
        let mut buf = std::mem::take(&mut self.pending);
        let mut chunk = [0u8; 4096];
        loop {
            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let rest = buf.split_off(pos + 1);
                buf.truncate(pos);
                self.pending = rest;
                break;
            }
            if buf.len() > MAX_LINE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "link frame too large",
                ));
            }
            let n = self.inner.read(&mut chunk)?;
            if n == 0 {
                if buf.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "peer closed the link",
                    ));
                }
                break; // partial line at EOF — the caller sees what arrived
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        while buf.last() == Some(&b'\r') {
            buf.pop();
        }
        String::from_utf8(buf)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "link frame is not UTF-8"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn test_shared<T: LinkStream>(
        timing: Timing,
        dial: impl Fn(&str) -> io::Result<(T, T)> + Send + Sync + 'static,
    ) -> Arc<Shared<T>> {
        Arc::new(Shared::new(timing, Arc::new(dial), Arc::new(|| {})))
    }

    type FakeClosed = Arc<(Mutex<bool>, Condvar)>;

    fn close_fake(closed: &FakeClosed) {
        let (lock, changed) = &**closed;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        changed.notify_all();
    }

    /// The connection's reader end blocks here until either side closes it.
    struct FakeStream {
        closed: FakeClosed,
        fail_writes: Arc<std::sync::atomic::AtomicBool>,
    }

    impl LinkStream for FakeStream {
        fn write_line(&mut self, _line: &str) -> io::Result<()> {
            if self.fail_writes.load(Ordering::SeqCst) {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "write failed"));
            }
            let (lock, _) = &*self.closed;
            if *lock.lock().unwrap_or_else(|e| e.into_inner()) {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"));
            }
            Ok(())
        }

        fn read_line(&mut self) -> io::Result<String> {
            let (lock, changed) = &*self.closed;
            let mut closed = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*closed {
                closed = changed.wait(closed).unwrap_or_else(|e| e.into_inner());
            }
            Err(io::Error::new(io::ErrorKind::UnexpectedEof, "closed"))
        }

        fn shutdown(&self) -> io::Result<()> {
            close_fake(&self.closed);
            Ok(())
        }
    }

    /// Dropping the test's peer closes the fake connection.
    struct FakePeer {
        closed: FakeClosed,
        fail_writes: Arc<std::sync::atomic::AtomicBool>,
    }

    impl FakePeer {
        fn fail_writes(&self) {
            self.fail_writes.store(true, Ordering::SeqCst);
        }
    }

    impl Drop for FakePeer {
        fn drop(&mut self) {
            close_fake(&self.closed);
        }
    }

    fn connected_pair() -> (FakeStream, FakeStream, FakePeer) {
        let closed = Arc::new((Mutex::new(false), Condvar::new()));
        let fail_writes = Arc::new(std::sync::atomic::AtomicBool::new(false));
        (
            FakeStream {
                closed: Arc::clone(&closed),
                fail_writes: Arc::clone(&fail_writes),
            },
            FakeStream {
                closed: Arc::clone(&closed),
                fail_writes: Arc::clone(&fail_writes),
            },
            FakePeer {
                closed,
                fail_writes,
            },
        )
    }

    fn wait_until(deadline: Instant, mut ready: impl FnMut() -> bool, what: &str) {
        while !ready() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::sleep(ms(5));
        }
    }

    /// The derivation is a port: the Go `Path` and this `path` must agree
    /// byte-for-byte on the shared inputs — the salt, the hash, the shrink
    /// — or the two halves of the Package dial different sockets.
    fn sha_hex(input: &str) -> String {
        hex(&Sha256::digest(input))
    }

    #[test]
    fn path_is_the_go_derivation() {
        let sid = "0193b2c4-7f11-7a2b-9c3d-8e6f5a4b2c1d";
        let dir = link_dir();
        let hash = sha_hex(&format!("{SALT}{sid}"));
        // Go: name := "p" + hash[:16] + ".sock", under the same directory.
        let want = dir.join(format!("p{}.sock", &hash[..16]));
        assert_eq!(
            path(sid).expect("derives"),
            want,
            "the Go link and this port must agree"
        );
        // A different session id is a different socket.
        assert_ne!(path(&format!("{sid}-b")).expect("derives"), want);
        // No session id, no path — the same refusal the Go side gives.
        assert!(path("").is_err());
    }

    #[test]
    fn dispatch_reaches_the_registered_handler_only() {
        use std::sync::atomic::AtomicI32;
        static HITS: AtomicI32 = AtomicI32::new(0);
        let link = Link::new();
        let off = link.on("test:channel", |_| {
            HITS.fetch_add(1, Ordering::SeqCst);
        });
        link.dispatch_line(r#"{"event":{"channel":"test:channel","data":{"x":1}}}"#);
        link.dispatch_line(r#"{"event":{"channel":"test:other","data":1}}"#);
        link.dispatch_line(r#"{"no":"event"}"#);
        assert_eq!(HITS.load(Ordering::SeqCst), 1, "exactly the matching event");
        off();
        link.dispatch_line(r#"{"event":{"channel":"test:channel","data":{}}}"#);
        assert_eq!(HITS.load(Ordering::SeqCst), 1, "the unsubscribe removed it");
    }

    #[test]
    fn two_link_instances_keep_separate_handlers_and_connections() {
        use std::sync::atomic::AtomicUsize;
        let a = Link::new();
        let b = Link::new();
        let a_hits = Arc::new(AtomicUsize::new(0));
        let b_hits = Arc::new(AtomicUsize::new(0));
        let a_off = a.on("iso:channel", {
            let hits = a_hits.clone();
            move |_| {
                hits.fetch_add(1, Ordering::SeqCst);
            }
        });
        let _b_off = b.on("iso:channel", {
            let hits = b_hits.clone();
            move |_| {
                hits.fetch_add(1, Ordering::SeqCst);
            }
        });
        a.dispatch_line(r#"{"event":{"channel":"iso:channel","data":{}}}"#);
        assert_eq!(a_hits.load(Ordering::SeqCst), 1);
        assert_eq!(b_hits.load(Ordering::SeqCst), 0, "A dispatched into B");
        b.dispatch_line(r#"{"event":{"channel":"iso:channel","data":{}}}"#);
        assert_eq!(a_hits.load(Ordering::SeqCst), 1);
        assert_eq!(b_hits.load(Ordering::SeqCst), 1);
        a_off();
        a.dispatch_line(r#"{"event":{"channel":"iso:channel","data":{}}}"#);
        assert_eq!(a_hits.load(Ordering::SeqCst), 1);
        assert_eq!(b_hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn emit_without_a_connection_fails() {
        // No supervisor was started for this test process's generation… but a
        // parallel test may have one: supersede everything first.
        let link = Link::new();
        link.stop();
        assert!(
            link.emit("test:channel", json!({})).is_err(),
            "an emit with no connection must fail — the callers fall back exactly as with no listener"
        );
    }

    #[test]
    fn emit_fails_fast_without_dialing_while_disconnected() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let dial_attempts = Arc::clone(&attempts);
        let link: Arc<Shared<FakeStream>> = test_shared(
            Timing {
                first_delay: ms(400),
                retry_delay: ms(400),
            },
            move |_session| {
                dial_attempts.fetch_add(1, Ordering::SeqCst);
                Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "no listener",
                ))
            },
        );
        link.start("emit-fast".to_string());
        let err = link
            .emit("test:channel", json!({}))
            .expect_err("disconnected emit must fail fast");
        assert_eq!(err.kind(), io::ErrorKind::NotConnected);
        assert_eq!(attempts.load(Ordering::SeqCst), 0, "emit must never dial");
        link.stop();
    }

    #[test]
    fn supervisor_schedules_first_attempt_retries_and_reconnects() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let times = Arc::new(Mutex::new(Vec::new()));
        let peers = Arc::new(Mutex::new(Vec::new()));
        let dial_attempts = Arc::clone(&attempts);
        let dial_times = Arc::clone(&times);
        let dial_peers = Arc::clone(&peers);
        let link = test_shared(
            Timing {
                first_delay: ms(40),
                retry_delay: ms(60),
            },
            move |_session| {
                let n = dial_attempts.fetch_add(1, Ordering::SeqCst) + 1;
                dial_times.lock().unwrap().push(Instant::now());
                if n <= 2 {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "no listener",
                    ));
                }
                let (main, reader, peer) = connected_pair();
                dial_peers.lock().unwrap().push(peer);
                Ok((main, reader))
            },
        );
        let started = Instant::now();
        link.start("schedule".to_string());

        wait_until(
            started + Duration::from_secs(2),
            || attempts.load(Ordering::SeqCst) >= 3,
            "supervisor never made its three scheduled attempts",
        );
        wait_until(
            started + Duration::from_secs(2),
            || link.is_connected(),
            "the successful third attempt was never installed",
        );
        let installed_attempts = attempts.load(Ordering::SeqCst);
        std::thread::sleep(ms(180));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            installed_attempts,
            "a connected supervisor must not poll on the retry interval"
        );

        let schedule = times.lock().unwrap().clone();
        assert_eq!(schedule.len(), 3);
        assert!(
            schedule[0].duration_since(started) >= ms(35),
            "first attempt ran before the initial delay"
        );
        assert!(
            schedule[1].duration_since(schedule[0]) >= ms(55),
            "first failure retried too soon"
        );
        assert!(
            schedule[2].duration_since(schedule[1]) >= ms(55),
            "second failure retried too soon"
        );

        let dropped_at = Instant::now();
        peers.lock().unwrap().clear();
        wait_until(
            dropped_at + Duration::from_secs(2),
            || attempts.load(Ordering::SeqCst) >= 4,
            "supervisor never reconnected after the disconnect",
        );
        wait_until(
            dropped_at + Duration::from_secs(2),
            || link.is_connected(),
            "the post-disconnect attempt was never installed",
        );
        let after_disconnect = times.lock().unwrap().clone();
        assert!(
            after_disconnect[3].duration_since(dropped_at) >= ms(55),
            "a later disconnect must wait the retry interval before dialing"
        );
        link.stop();
        assert!(!link.is_connected());
    }

    #[test]
    fn stop_interrupts_retry_wait_and_prevents_reconnect() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let dial_attempts = Arc::clone(&attempts);
        let link: Arc<Shared<FakeStream>> = test_shared(
            Timing {
                first_delay: ms(20),
                retry_delay: ms(60),
            },
            move |_session| {
                dial_attempts.fetch_add(1, Ordering::SeqCst);
                Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "no listener",
                ))
            },
        );
        link.start("stop".to_string());
        wait_until(
            Instant::now() + Duration::from_secs(2),
            || attempts.load(Ordering::SeqCst) >= 1,
            "the first attempt never ran",
        );
        link.stop();
        let attempts_at_stop = attempts.load(Ordering::SeqCst);
        std::thread::sleep(ms(180));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            attempts_at_stop,
            "a stopped generation must not reconnect"
        );
    }

    #[test]
    fn session_replacement_discards_stale_supervisor() {
        let sessions = Arc::new(Mutex::new(Vec::new()));
        let dial_sessions = Arc::clone(&sessions);
        let link: Arc<Shared<FakeStream>> = test_shared(
            Timing {
                first_delay: ms(120),
                retry_delay: ms(20),
            },
            move |session| {
                dial_sessions.lock().unwrap().push(session.to_string());
                Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "no listener",
                ))
            },
        );
        link.start("old".to_string());
        link.start("new".to_string());
        wait_until(
            Instant::now() + Duration::from_secs(2),
            || sessions.lock().unwrap().iter().any(|s| s == "new"),
            "the replacement session never started dialing",
        );
        std::thread::sleep(ms(80));
        let seen = sessions.lock().unwrap().clone();
        assert!(
            seen.iter().all(|s| s == "new"),
            "a stale generation dialed its old session: {seen:?}"
        );
        link.stop();
    }

    #[test]
    fn emit_write_failure_triggers_scheduled_reconnect() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let times = Arc::new(Mutex::new(Vec::new()));
        let peers = Arc::new(Mutex::new(Vec::new()));
        let dial_attempts = Arc::clone(&attempts);
        let dial_times = Arc::clone(&times);
        let dial_peers = Arc::clone(&peers);
        let link = test_shared(
            Timing {
                first_delay: ms(20),
                retry_delay: ms(60),
            },
            move |_session| {
                dial_attempts.fetch_add(1, Ordering::SeqCst);
                dial_times.lock().unwrap().push(Instant::now());
                let (main, reader, peer) = connected_pair();
                dial_peers.lock().unwrap().push(peer);
                Ok((main, reader))
            },
        );
        link.start("write-failure".to_string());
        wait_until(
            Instant::now() + Duration::from_secs(2),
            || link.is_connected(),
            "the first connection was never installed",
        );
        peers.lock().unwrap()[0].fail_writes();
        let failed_at = Instant::now();
        let err = link
            .emit("test:channel", json!({}))
            .expect_err("the failed write must be reported");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert!(
            !link.is_connected(),
            "emit must forget a connection whose write failed"
        );
        wait_until(
            failed_at + Duration::from_secs(2),
            || attempts.load(Ordering::SeqCst) >= 2,
            "the supervisor never retried after the failed write",
        );
        wait_until(
            failed_at + Duration::from_secs(2),
            || link.is_connected(),
            "the retry after the failed write was never installed",
        );
        let retry_times = times.lock().unwrap().clone();
        assert!(
            retry_times[1].duration_since(failed_at) >= ms(55),
            "a failed write must resume the retry schedule"
        );
        link.stop();
    }

    #[test]
    fn stop_during_dial_discards_stale_connection() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let dial_attempts = Arc::clone(&attempts);
        let dial_started = Arc::new(Mutex::new(started_tx));
        let dial_release = Arc::new(Mutex::new(release_rx));
        let peers = Arc::new(Mutex::new(Vec::new()));
        let dial_peers = Arc::clone(&peers);
        let link = test_shared(
            Timing {
                first_delay: ms(10),
                retry_delay: ms(20),
            },
            move |_session| {
                dial_attempts.fetch_add(1, Ordering::SeqCst);
                let _ = dial_started.lock().unwrap().send(());
                let _ = dial_release.lock().unwrap().recv();
                let (main, reader, peer) = connected_pair();
                // Keep the peer alive: an erroneously installed connection
                // must remain observable rather than EOF away.
                dial_peers.lock().unwrap().push(peer);
                Ok((main, reader))
            },
        );
        link.start("stale-dial".to_string());
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the dial never started");
        link.stop();
        release_tx.send(()).expect("release the blocked dial");
        std::thread::sleep(ms(80));
        assert!(
            !link.is_connected(),
            "a stopped dial installed its connection"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }
}
