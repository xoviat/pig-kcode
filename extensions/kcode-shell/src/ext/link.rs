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
//! this session's `sandbox.json` default, an ask fails closed through its
//! own path, and the pig-pwr hold keeps asking until a status arrives.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[cfg(unix)]
use std::os::unix::net::UnixStream;
#[cfg(windows)]
use uds_windows::UnixStream;

/// One frame's read budget (the engine's link used the same bound).
const MAX_LINE_BYTES: usize = 256 * 1024;

/// The Go link's `linkSocketSalt`, byte-identical: both ends hash
/// `salt + session_id`, so the derivation cannot drift.
const SALT: &str = "pi-subagents:parent-link:v1\0";

/// The Go link's `minLinkHashHex`: a shrink may land on `p` + 8 hex chars.
const MIN_HASHED_HEX: usize = 8;

/// Pause between dial attempts while the agent's listener is not (yet) up.
const DIAL_INTERVAL: Duration = Duration::from_millis(250);

/// The connection generation: bumped by [`start`] and [`stop`], so a pump
/// thread from a previous session knows it is superseded and its socket is
/// not the one to clear or use.
static GEN: AtomicU64 = AtomicU64::new(0);

/// The live connection (the writer side; the pump keeps a clone for
/// reading, so a blocking read never holds the lock a push needs).
static STREAM: Mutex<Option<Stream>> = Mutex::new(None);

/// The event handlers this end registered: channel → (id, handler).
static HANDLERS: Mutex<Option<Handlers>> = Mutex::new(None);

type Handler = Arc<dyn Fn(&Value) + Send + Sync>;
type Handlers = HashMap<String, Vec<(u64, Handler)>>;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Start the client for this session's agent: a pump thread that connects,
/// says hello with this session's id and the shell role, then reads events
/// until the connection dies — and reconnects, for as long as this
/// generation is the current one. Idempotent per generation: calling it
/// again supersedes the previous pump (and its socket).
pub fn start(session_id: String) {
    let my = GEN.fetch_add(1, Ordering::SeqCst) + 1;
    drop_current();
    if session_id.is_empty() {
        crate::bg::dbg::trace(json!({"phase": "link_start_without_session"}));
        return;
    }
    std::thread::spawn(move || pump(session_id, my));
}

/// Close the connection and supersede the pump: every later emit fails
/// until a new [`start`], and the reader loop leaves on its next line.
pub fn stop() {
    GEN.fetch_add(1, Ordering::SeqCst);
    drop_current();
}

/// Shut the current connection down, if it is there.
fn drop_current() {
    let mut g = lock(&STREAM);
    if let Some(s) = g.take() {
        let _ = s.shutdown();
    }
}

/// Subscribe a handler to the events arriving on channel. The returned
/// closure unsubscribes exactly this registration; calling it twice is
/// harmless.
pub fn on(
    channel: &str,
    handler: impl Fn(&Value) + Send + Sync + 'static,
) -> Box<dyn FnOnce() + Send> {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    {
        let mut g = lock(&HANDLERS);
        g.get_or_insert_with(HashMap::new)
            .entry(channel.to_string())
            .or_default()
            .push((id, Arc::new(handler)));
    }
    let channel = channel.to_string();
    Box::new(move || {
        let mut g = lock(&HANDLERS);
        if let Some(list) = g.as_mut().and_then(|h| h.get_mut(&channel)) {
            list.retain(|(held, _)| *held != id);
        }
    })
}

/// Push one event to the agent. It fails when no connection is up — the
/// callers treat that exactly as they treated a bus emit with no listener:
/// the pig-pwr hold keeps asking, the permission publish is retried until
/// an answer lands, and an ask fails closed.
pub fn emit(channel: &str, data: Value) -> io::Result<()> {
    let line = json!({"event": {"channel": channel, "data": data}}).to_string();
    let mut g = lock(&STREAM);
    match g.as_mut() {
        Some(stream) => {
            let result = stream.write_line(&line);
            if result.is_err() {
                *g = None; // a broken socket is gone: the pump's read loop clears it too
            }
            result
        }
        None => Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "the agent link is not connected",
        )),
    }
}

/// The pump: dial, hello, read — reconnecting until this generation is
/// superseded. A path that cannot be derived (or a directory that fails
/// the Go dialer's check) is permanent for the session: traced once, no
/// retry loop.
fn pump(session_id: String, my: u64) {
    let path = match path(&session_id) {
        Ok(p) => p,
        Err(e) => {
            crate::bg::dbg::trace(json!({"phase": "link_path_failed", "err": e}));
            return;
        }
    };
    if let Err(e) = check_dial_dir(path.parent().unwrap_or(Path::new(""))) {
        crate::bg::dbg::trace(json!({"phase": "link_dir_refused", "err": e}));
        return;
    }
    while GEN.load(Ordering::SeqCst) == my {
        if let Ok((main, mut reader)) = connect(&path, &session_id) {
            {
                if GEN.load(Ordering::SeqCst) != my {
                    let _ = main.shutdown();
                    return;
                }
                *lock(&STREAM) = Some(main);
                // The agent is reachable now: publish the status we owe it
                // (the session-start emission may have raced the connect).
                crate::ext::events::publish_on_connect();
                loop {
                    if GEN.load(Ordering::SeqCst) != my {
                        break;
                    }
                    match reader.read_line() {
                        Ok(line) => dispatch(&line),
                        Err(_) => break, // the agent went away (or we were superseded): reconnect
                    }
                }
                if GEN.load(Ordering::SeqCst) == my {
                    *lock(&STREAM) = None;
                }
            }
        }
        // The agent's listener may still be starting: a short pause
        // between dial rounds (a refused connect is instant).
        std::thread::sleep(DIAL_INTERVAL);
    }
}

/// Dial the agent's endpoint and say hello: this session's id with the
/// shell role, which is what makes the server's Emit target this
/// connection.
fn connect(path: &Path, session_id: &str) -> io::Result<(Stream, Stream)> {
    let mut main = Stream::connect(path)?;
    main.write_line(
        &json!({"hello": {"session": session_id, "role": "shell"}}).to_string(),
    )?;
    let reader = main.try_clone()?;
    Ok((main, reader))
}

/// One incoming line: an event dispatches to the channel's handlers;
/// anything else is not this protocol (the agent sends the shell events
/// and nothing else) and is dropped.
fn dispatch(line: &str) {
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
        let g = lock(&HANDLERS);
        g.as_ref()
            .and_then(|h| h.get(channel))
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
    if cfg!(target_os = "macos") {  // Go says "darwin"; Rust says "macos" — same platform, the 103-byte sun_path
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
            return Err(format!("parent link directory has unsafe mode {perm:04o} (want 0700)"));
        }
        let uid = meta.uid();
        let me = unsafe { libc::getuid() };
        if uid != me {
            return Err(format!("parent link directory is owned by uid {uid}, want {me}"));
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

    /// Clone the socket for the pump's reader: the writer stays in
    /// `STREAM`, the pending-frame buffer belongs to whoever reads.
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
                return Err(io::Error::new(io::ErrorKind::InvalidData, "link frame too large"));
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
        assert_eq!(path(sid).expect("derives"), want, "the Go link and this port must agree");
        // A different session id is a different socket.
        assert_ne!(path(&format!("{sid}-b")).expect("derives"), want);
        // No session id, no path — the same refusal the Go side gives.
        assert!(path("").is_err());
    }

    #[test]
    fn dispatch_reaches_the_registered_handler_only() {
        use std::sync::atomic::AtomicI32;
        static HITS: AtomicI32 = AtomicI32::new(0);
        let off = on("test:channel", |_| {
            HITS.fetch_add(1, Ordering::SeqCst);
        });
        dispatch(r#"{"event":{"channel":"test:channel","data":{"x":1}}}"#);
        dispatch(r#"{"event":{"channel":"test:other","data":1}}"#);
        dispatch(r#"{"no":"event"}"#);
        assert_eq!(HITS.load(Ordering::SeqCst), 1, "exactly the matching event");
        off();
        dispatch(r#"{"event":{"channel":"test:channel","data":{}}}"#);
        assert_eq!(HITS.load(Ordering::SeqCst), 1, "the unsubscribe removed it");
    }

    #[test]
    fn emit_without_a_connection_fails() {
        // No pump was started for this test process's generation… but a
        // parallel test may have one: supersede everything first.
        stop();
        assert!(
            emit("test:channel", json!({})).is_err(),
            "an emit with no connection must fail — the callers fall back exactly as with no listener"
        );
    }
}
