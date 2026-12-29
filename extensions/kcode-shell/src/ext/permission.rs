//! The permission bridge to the **agent extension** — the Package's other
//! half owns the permission mode and the prompts.
//!
//! Two directions over the Package's persistent link ([`crate::ext::link`],
//! the client dialing this session's agent server), one connection kept for
//! the whole session:
//!
//! - **mode**: we subscribe `agent:permission` FIRST, then ask for the
//!   current mode (`agent:permission.request`) — every half second for up
//!   to half a minute, until an answer lands. The agent answers on
//!   `agent:permission` (`cause:"request"`), and also publishes at its own
//!   `session_start` (`cause:"session-start"`) — so however the two
//!   session_starts and the connect interleaved, exactly one answer lands.
//!   Until it does (or if the agent extension is not loaded at all) this
//!   session's own `sandbox.json` default applies, exactly as before.
//! - **asks**: an escalation emits `agent:permission.ask` with an id and
//!   blocks on `agent:permission.answer` for the same id. The prompt itself
//!   originates in the agent extension, where the UI is; no answer by the
//!   deadline fails closed (`escalate::approve` turns the error into
//!   "nothing was executed").
//!
//! Everything here was written against `pi.events` and only the transport
//! moved: the channels, the payloads, the ids and the fail-closed rules are
//! unchanged.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use pig_sdk::Context;
use serde_json::{json, Value};

use crate::escalate::Decision;
use crate::ext::link;
use crate::policy::Mode;

/// The mode the agent extension publishes here (agent → shell).
pub const MODE_CHANNEL: &str = "agent:permission";
/// "What is the mode now?" (shell → agent); the answer rides [`MODE_CHANNEL`].
pub const MODE_REQUEST_CHANNEL: &str = "agent:permission.request";
/// One escalation ask (shell → agent): id, dialog title, the request.
pub const ASK_CHANNEL: &str = "agent:permission.ask";
/// The verdict for one ask (agent → shell): id, allow, reason.
pub const ANSWER_CHANNEL: &str = "agent:permission.answer";

/// How long one ask waits for the agent extension's verdict. The prompt is
/// a human dialog — the bound exists so a missing agent (or a session that
/// went away mid-ask) denies instead of hanging the call forever.
const ASK_TIMEOUT: Duration = Duration::from_secs(300);

/// How long the mode request keeps asking (the pig-pwr hold's wait window,
/// for the same reason): an agent that never answers means no agent, and
/// the config default is the answer for that session.
const MODE_REQUEST_WINDOW: Duration = Duration::from_secs(30);
/// The pause between mode requests while waiting for the first answer.
const MODE_REQUEST_INTERVAL: Duration = Duration::from_millis(500);

/// The mode the agent extension last published (`None` = not yet).
static MODE: Mutex<Option<Mode>> = Mutex::new(None);
/// In-flight asks: id → the verdict channel of the caller blocked on it.
static WAITERS: Mutex<Option<HashMap<String, mpsc::Sender<Decision>>>> = Mutex::new(None);
/// The link subscriptions this extension bound for the newest session.
static SUBS: Mutex<Option<LinkSubs>> = Mutex::new(None);

type LinkSubs = Vec<Box<dyn FnOnce() + Send>>;
/// The mode-request retry's generation: a new install (or an uninstall)
/// supersedes the previous retry thread.
static MODE_REQ_GEN: AtomicU64 = AtomicU64::new(0);
/// A mode request past its window gives up (checked between retries).
static MODE_REQUEST_GIVE_UP: AtomicBool = AtomicBool::new(false);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The mode the agent extension published, if any.
pub fn bus_mode() -> Option<Mode> {
    *lock(&MODE)
}

/// The mode every spawn runs under: the process-wide `/permissions` override,
/// else the mode the agent extension published, else this session's
/// `sandbox.json` default.
pub fn effective(config_default: Mode) -> Mode {
    crate::policy::resolve_effective_mode(
        crate::policy::permission::get(),
        bus_mode().unwrap_or(config_default),
    )
}

/// Wire both endpoints for this session and start asking for the current
/// mode: subscribe first, then request — the agent answers on whichever
/// path lands first. A previous session's subscriptions are released
/// first, so a reload never answers twice.
pub fn install() {
    uninstall();
    let mut subs: LinkSubs = Vec::new();
    subs.push(link::on(MODE_CHANNEL, |data| {
        if let Some(parsed) = data
            .get("mode")
            .and_then(Value::as_str)
            .and_then(crate::policy::parse_mode)
        {
            *lock(&MODE) = Some(parsed);
        }
    }));
    subs.push(link::on(ANSWER_CHANNEL, |data| {
        answer(data);
    }));
    *lock(&SUBS) = Some(subs);

    // Ask until an answer lands: the connection may still be dialing and
    // the agent's handlers may still be binding, so one request is not
    // enough — the retry covers every interleaving, and a shell without
    // the agent stops at the window with its config default.
    MODE_REQUEST_GIVE_UP.store(false, Ordering::SeqCst);
    let my = MODE_REQ_GEN.fetch_add(1, Ordering::SeqCst) + 1;
    std::thread::spawn(move || {
        let deadline = Instant::now() + MODE_REQUEST_WINDOW;
        while MODE_REQ_GEN.load(Ordering::SeqCst) == my
            && !MODE_REQUEST_GIVE_UP.load(Ordering::SeqCst)
            && bus_mode().is_none()
            && Instant::now() < deadline
        {
            // A failure here is "not connected yet": the next round asks
            // again, and a success without an answer is retried the same
            // way (the answer overwrites with the same value).
            let _ = link::emit(MODE_REQUEST_CHANNEL, json!({}));
            std::thread::sleep(MODE_REQUEST_INTERVAL);
        }
    });
}

/// Release the subscriptions and forget the published mode — the next
/// session starts from its own config default and re-asks.
pub fn uninstall() {
    MODE_REQ_GEN.fetch_add(1, Ordering::SeqCst); // supersede the retry thread
    MODE_REQUEST_GIVE_UP.store(true, Ordering::SeqCst);
    *lock(&SUBS) = None; // dropping the closures unsubscribes them
    *lock(&MODE) = None;
    if let Some(waiters) = lock(&WAITERS).take() {
        drop(waiters); // every blocked ask sees a disconnected channel and fails closed
    }
}

/// One escalation ask over the link: emit it, then block for the verdict.
/// Any transport problem or a missed deadline is an error — `approve`
/// turns it into "nothing was executed".
pub fn ask(
    ctx: &Context,
    title: &str,
    requested: &str,
    justification: &str,
    summary: &str,
) -> Result<Decision, String> {
    let id = next_ask_id();
    let (tx, rx) = mpsc::channel();
    {
        let mut waiters = lock(&WAITERS);
        waiters.get_or_insert_with(HashMap::new).insert(id.clone(), tx);
    }
    let emit = link::emit(
        ASK_CHANNEL,
        json!({
            "id": id,
            "title": title,
            "requested": requested,
            "justification": justification,
            "summary": summary,
            "session": ctx.get_session_id().unwrap_or_default(),
        }),
    );
    if let Err(e) = emit {
        forget_waiter(&id);
        trace_emit_failed(ASK_CHANNEL, &e);
        return Err(format!(
            "the permission ask could not reach the agent extension: {e} — nothing was executed"
        ));
    }
    let started = Instant::now();
    let verdict = rx.recv_timeout(ASK_TIMEOUT);
    forget_waiter(&id);
    verdict.map_err(|e| match e {
        mpsc::RecvTimeoutError::Timeout => format!(
            "the agent extension did not answer the permission ask within {}s — nothing was executed",
            ASK_TIMEOUT.as_secs()
        ),
        mpsc::RecvTimeoutError::Disconnected => format!(
            "the permission ask was dropped before the agent extension answered (after {:?}) — nothing was executed",
            started.elapsed()
        ),
    })
}

/// Route one verdict to the ask waiting on its id.
fn answer(data: &Value) {
    let (Some(id), Some(allow)) = (
        data.get("id").and_then(Value::as_str),
        data.get("allow").and_then(Value::as_bool),
    ) else {
        return;
    };
    let reason = data
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let waiter = lock(&WAITERS)
        .as_mut()
        .and_then(|waiters| waiters.remove(id));
    if let Some(tx) = waiter {
        let _ = tx.send(Decision {
            choice: if allow { "Approve" } else { "Deny" }.into(),
            reason,
        });
    }
}

fn forget_waiter(id: &str) {
    if let Some(waiters) = lock(&WAITERS).as_mut() {
        waiters.remove(id);
    }
}

/// A child's ask id: process-unique and short enough to quote back in the
/// agent's dialog (`ask-<pid>-<32-bit random>`).
fn next_ask_id() -> String {
    let mut b = [0u8; 4];
    let rand = if getrandom::fill(&mut b).is_ok() {
        u32::from_le_bytes(b)
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u32)
            .unwrap_or(0)
    };
    format!("ask-{:x}-{:08x}", std::process::id(), rand)
}

// The link never fails the caller: an emission with no connection is
// traced (like every other transport failure in this extension) and the
// session carries on — the mode falls back to the config default and an
// ask fails closed through its own emit path.
fn trace_emit_failed(channel: &str, err: &std::io::Error) {
    crate::bg::dbg::trace(json!({
        "phase": "permission_link_emit_failed", "channel": channel, "err": err.to_string()
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_bus_mode(m: Option<Mode>) {
        *lock(&MODE) = m;
    }

    #[test]
    fn the_agent_mode_beats_the_config_default() {
        set_bus_mode(None);
        assert_eq!(effective(Mode::WorkspaceWrite), Mode::WorkspaceWrite, "no answer yet: the config default");
        set_bus_mode(Some(Mode::Readonly));
        assert_eq!(effective(Mode::WorkspaceWrite), Mode::Readonly, "the agent's mode wins");
        set_bus_mode(None);
    }

    #[test]
    fn a_verdict_routes_to_its_ask() {
        let (tx, rx) = mpsc::channel();
        {
            let mut waiters = lock(&WAITERS);
            waiters.get_or_insert_with(HashMap::new).insert("ask-1".into(), tx);
        }
        answer(&json!({"id": "ask-1", "allow": true, "reason": ""}));
        let d = rx.try_recv().expect("the verdict");
        assert_eq!(d.choice, "Approve");
        assert!(d.reason.is_empty());
        assert!(lock(&WAITERS).as_ref().map(|w| w.is_empty()).unwrap_or(true));

        let (tx, rx) = mpsc::channel();
        {
            let mut waiters = lock(&WAITERS);
            waiters.get_or_insert_with(HashMap::new).insert("ask-2".into(), tx);
        }
        answer(&json!({"id": "ask-2", "allow": false, "reason": "nope"}));
        let d = rx.try_recv().expect("the verdict");
        assert_eq!(d.choice, "Deny");
        assert_eq!(d.reason, "nope");

        // a verdict with no id, or for an ask nobody waits on, is dropped
        answer(&json!({"allow": true}));
        answer(&json!({"id": "gone", "allow": true}));
    }
}
