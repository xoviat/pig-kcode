//! The permission bridge to the **agent extension** — the Package's other
//! half owns the permission mode and the prompts.
//!
//! Two directions over the Package's persistent link ([`crate::ext::link`],
//! the client dialing this session's agent server), one connection kept for
//! the whole session:
//!
//! - **mode**: we subscribe `agent:permission` FIRST. Connection
//!   establishment makes one `agent:permission.request`, and reinstalling
//!   the handlers on a live link does the same. The agent answers on
//!   `agent:permission` (`cause:"request"`) and also publishes at its own
//!   `session_start` (and whenever its policy changes). The agent owns the
//!   policy (a root `/permissions` override or a child's mirrored parent
//!   policy); the shell keeps no override of its own. Until an answer arrives
//!   (or if the agent extension is absent) this session's own `sandbox.json`
//!   default applies.
//! - **asks**: an escalation emits `agent:permission.ask` with an id and
//!   blocks on `agent:permission.answer` for the same id. The prompt itself
//!   originates in the agent extension, where the UI is; no answer by the
//!   deadline fails closed (`escalate::approve` turns the error into
//!   "nothing was executed").
//! - **set**: `/permissions <mode>` emits `agent:permission.set` and waits
//!   for `agent:permission.set.answer`, so the root agent's override changes
//!   once, is published to every shell, and propagates to children. A child
//!   agent refuses the change because its policy mirrors the parent.
//!
//! Everything here was written against `pi.events` and only the transport
//! moved: the channels, the payloads, the ids and the fail-closed rules are
//! unchanged.

use std::collections::HashMap;
use std::sync::mpsc;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use pig_sdk::Context;
use serde_json::{json, Value};

use crate::escalate::Decision;
use crate::policy::Mode;
use crate::runner::converge::Engine;

/// The mode the agent extension publishes here (agent → shell).
pub const MODE_CHANNEL: &str = "agent:permission";
/// "What is the mode now?" (shell → agent); the answer rides [`MODE_CHANNEL`].
pub const MODE_REQUEST_CHANNEL: &str = "agent:permission.request";
/// One escalation ask (shell → agent): id, dialog title, the request.
pub const ASK_CHANNEL: &str = "agent:permission.ask";
/// The verdict for one ask (agent → shell): id, allow, reason.
pub const ANSWER_CHANNEL: &str = "agent:permission.answer";
/// One `/permissions <mode>` request (shell → agent): id, mode.
pub const SET_CHANNEL: &str = "agent:permission.set";
/// The acknowledgement for one set request (agent → shell): id, ok, mode/source.
pub const SET_ANSWER_CHANNEL: &str = "agent:permission.set.answer";

/// How long one ask waits for the agent extension's verdict. The prompt is
/// a human dialog — the bound exists so a missing agent (or a session that
/// went away mid-ask) denies instead of hanging the call forever.
const ASK_TIMEOUT: Duration = Duration::from_secs(300);
/// Bound for one `/permissions` round-trip to the agent.
const SET_TIMEOUT: Duration = Duration::from_secs(5);

/// One published policy snapshot from the agent extension.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PublishedMode {
    mode: Mode,
    source: Option<String>,
}

type LinkSubs = Vec<Box<dyn FnOnce() + Send>>;

/// One extension instance's permission bridge state: its published mode,
/// in-flight ask/set waiters, link subscriptions and (when attached) its own
/// link and policy engine. Two logical sessions sharing a cell process each
/// own a Permission and never share these fields.
#[derive(Clone)]
pub struct Permission {
    inner: std::sync::Arc<PermissionInner>,
}

struct PermissionInner {
    link: Option<std::sync::Arc<crate::ext::link::Link>>,
    engine: Option<std::sync::Arc<Engine>>,
    state: Mutex<PermState>,
}

struct PermState {
    mode: Option<PublishedMode>,
    waiters: Option<HashMap<String, mpsc::Sender<Decision>>>,
    set_waiters: Option<HashMap<String, mpsc::Sender<SetOutcome>>>,
    subs: Option<LinkSubs>,
}

#[derive(Debug, Clone, Default)]
struct SetOutcome {
    ok: bool,
    error: String,
    mode: Option<Mode>,
    source: Option<String>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Permission {
    pub fn new(
        link: Option<std::sync::Arc<crate::ext::link::Link>>,
        engine: Option<std::sync::Arc<Engine>>,
    ) -> Self {
        Permission {
            inner: std::sync::Arc::new(PermissionInner {
                link,
                engine,
                state: Mutex::new(PermState {
                    mode: None,
                    waiters: None,
                    set_waiters: None,
                    subs: None,
                }),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, PermState> {
        lock(&self.inner.state)
    }

    fn link(&self) -> Option<std::sync::Arc<crate::ext::link::Link>> {
        self.inner.link.clone()
    }

    /// The mode the agent extension published, if any.
    pub fn bus_mode(&self) -> Option<Mode> {
        self.lock().mode.as_ref().map(|p| p.mode)
    }

    /// The source label shown by `/permissions` status.
    pub fn mode_source_label(&self) -> String {
        let guard = self.lock();
        match guard.mode.as_ref() {
            Some(p) => match p.source.as_deref() {
                Some("override") => "/permissions override".to_string(),
                Some("parent") => "parent agent".to_string(),
                Some("config") => "config default".to_string(),
                Some(other) => other.to_string(),
                None => "agent".to_string(),
            },
            None => "config default".to_string(),
        }
    }

    /// The mode every spawn runs under: the mode the agent extension published,
    /// else this session's `sandbox.json` default until the first answer.
    pub fn effective(&self, config_default: Mode) -> Mode {
        crate::policy::resolve_effective_mode(self.bus_mode(), config_default)
    }

    fn store_published(&self, mode: Mode, source: Option<String>) {
        self.lock().mode = Some(PublishedMode { mode, source });
        if let Some(engine) = &self.inner.engine {
            let _ = engine.sync_mode(mode);
        }
    }

    /// Wire the endpoints for this session and start asking for the current
    /// mode: subscribe first, then request — the agent answers on whichever
    /// path lands first. A previous session's subscriptions are released
    /// first, so a reload never answers twice.
    pub fn install(&self, _ctx: &Context) {
        self.uninstall();
        let Some(link) = self.link() else {
            return;
        };
        let mut subs: LinkSubs = Vec::new();
        {
            let this = self.clone();
            subs.push(link.on(MODE_CHANNEL, move |data| {
                if let Some(parsed) = data
                    .get("mode")
                    .and_then(Value::as_str)
                    .and_then(crate::policy::parse_mode)
                {
                    let source = data.get("source").and_then(Value::as_str).map(String::from);
                    this.store_published(parsed, source);
                }
            }));
            let this = self.clone();
            subs.push(link.on(ANSWER_CHANNEL, move |data| {
                this.answer(data);
            }));
            let this = self.clone();
            subs.push(link.on(SET_ANSWER_CHANNEL, move |data| {
                this.answer_set(data);
            }));
        }
        self.lock().subs = Some(subs);

        // Reinstalling on a live link refreshes the snapshot. Initial and
        // reconnect discovery is driven by link connection events instead.
        if link.is_connected() {
            self.request_mode();
        }
    }

    /// Release the subscriptions and forget the published mode — the next
    /// session starts from its own config default and re-asks.
    pub fn uninstall(&self) {
        let (subs, waiters, set_waiters) = {
            let mut st = self.lock();
            (st.subs.take(), st.waiters.take(), st.set_waiters.take())
        };
        drop(subs); // dropping the closures unsubscribes them
        self.lock().mode = None;
        drop(waiters); // every blocked ask sees a disconnected channel and fails closed
        drop(set_waiters);
    }

    /// Request the current mode once. The agent answers with an event; failure
    /// leaves the config default in force and is not retried by a polling loop.
    pub fn request_mode(&self) {
        if let Some(link) = self.link() {
            let _ = link.emit(MODE_REQUEST_CHANNEL, json!({}));
        }
    }

    /// Ask the agent extension to install a new root policy override, and wait
    /// for its ack. The agent also broadcasts `agent:permission`, so the local
    /// mode is current even if the command returns before that event arrives.
    pub fn request_set(&self, ctx: &Context, requested: Mode) -> Result<(Mode, String), String> {
        let id = next_request_id("set");
        let (tx, rx) = mpsc::channel();
        {
            let mut st = self.lock();
            st.set_waiters
                .get_or_insert_with(HashMap::new)
                .insert(id.clone(), tx);
        }
        let Some(link) = self.link() else {
            self.forget_set_waiter(&id);
            return Err("the permission change could not reach the agent extension: the link is not connected".to_string());
        };
        let emit = link.emit(
            SET_CHANNEL,
            json!({
                "id": id,
                "mode": requested.as_str(),
                "session": ctx.get_session_id().unwrap_or_default(),
            }),
        );
        if let Err(e) = emit {
            self.forget_set_waiter(&id);
            trace_emit_failed(SET_CHANNEL, &e);
            return Err(format!(
                "the permission change could not reach the agent extension: {e}"
            ));
        }
        let outcome = match rx.recv_timeout(SET_TIMEOUT) {
            Ok(o) => o,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.forget_set_waiter(&id);
                return Err(format!(
                    "the agent extension did not answer the permission change within {}s",
                    SET_TIMEOUT.as_secs()
                ));
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.forget_set_waiter(&id);
                return Err(
                    "the permission change was dropped before the agent extension answered"
                        .to_string(),
                );
            }
        };
        if !outcome.ok {
            return Err(if outcome.error.is_empty() {
                "the agent extension refused the permission change".to_string()
            } else {
                outcome.error
            });
        }
        let applied = outcome.mode.unwrap_or(requested);
        let source = outcome.source.unwrap_or_default();
        self.store_published(
            applied,
            if source.is_empty() {
                None
            } else {
                Some(source.clone())
            },
        );
        Ok((applied, source))
    }

    /// One escalation ask over the link: emit it, then block for the verdict.
    /// Any transport problem or a missed deadline is an error — `approve`
    /// turns it into "nothing was executed".
    pub fn ask(
        &self,
        ctx: &Context,
        title: &str,
        requested: &str,
        justification: &str,
        summary: &str,
    ) -> Result<Decision, String> {
        let id = next_request_id("ask");
        let (tx, rx) = mpsc::channel();
        {
            let mut st = self.lock();
            st.waiters
                .get_or_insert_with(HashMap::new)
                .insert(id.clone(), tx);
        }
        let Some(link) = self.link() else {
            self.forget_waiter(&id);
            return Err("the permission ask could not reach the agent extension: the link is not connected — nothing was executed".to_string());
        };
        let emit = link.emit(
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
            self.forget_waiter(&id);
            trace_emit_failed(ASK_CHANNEL, &e);
            return Err(format!(
            "the permission ask could not reach the agent extension: {e} — nothing was executed"
        ));
        }
        let started = Instant::now();
        let verdict = rx.recv_timeout(ASK_TIMEOUT);
        self.forget_waiter(&id);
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
    fn answer(&self, data: &Value) {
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
        let waiter = self
            .lock()
            .waiters
            .as_mut()
            .and_then(|waiters| waiters.remove(id));
        if let Some(tx) = waiter {
            let _ = tx.send(Decision {
                choice: if allow { "Approve" } else { "Deny" }.into(),
                reason,
            });
        }
    }

    /// Route one set acknowledgement to its waiting command.
    fn answer_set(&self, data: &Value) {
        let Some(id) = data.get("id").and_then(Value::as_str) else {
            return;
        };
        let waiter = self
            .lock()
            .set_waiters
            .as_mut()
            .and_then(|waiters| waiters.remove(id));
        if let Some(tx) = waiter {
            let outcome = SetOutcome {
                ok: data.get("ok").and_then(Value::as_bool).unwrap_or(false),
                error: data
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                mode: data
                    .get("mode")
                    .and_then(Value::as_str)
                    .and_then(crate::policy::parse_mode),
                source: data.get("source").and_then(Value::as_str).map(String::from),
            };
            let _ = tx.send(outcome);
        }
    }

    fn forget_waiter(&self, id: &str) {
        if let Some(waiters) = self.lock().waiters.as_mut() {
            waiters.remove(id);
        }
    }

    fn forget_set_waiter(&self, id: &str) {
        if let Some(waiters) = self.lock().set_waiters.as_mut() {
            waiters.remove(id);
        }
    }
}

/// A request id: process-unique and short enough to quote back in the
/// agent's dialog (`ask-<pid>-<32-bit random>` / `set-...`).
fn next_request_id(kind: &str) -> String {
    let mut b = [0u8; 4];
    let rand = if getrandom::fill(&mut b).is_ok() {
        u32::from_le_bytes(b)
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u32)
            .unwrap_or(0)
    };
    format!("{kind}-{:x}-{:08x}", std::process::id(), rand)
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

    fn p() -> Permission {
        Permission::new(None, None)
    }

    fn set_bus_mode(p: &Permission, m: Option<Mode>) {
        p.lock().mode = m.map(|mode| PublishedMode { mode, source: None });
    }

    #[test]
    fn the_agent_mode_beats_the_config_default() {
        let p = p();
        set_bus_mode(&p, None);
        assert_eq!(
            p.effective(Mode::WorkspaceWrite),
            Mode::WorkspaceWrite,
            "no answer yet: the config default"
        );
        set_bus_mode(&p, Some(Mode::Readonly));
        assert_eq!(
            p.effective(Mode::WorkspaceWrite),
            Mode::Readonly,
            "the agent's mode wins"
        );
        set_bus_mode(&p, None);
    }

    #[test]
    fn a_verdict_routes_to_its_ask() {
        let p = p();
        let (tx, rx) = mpsc::channel();
        p.lock()
            .waiters
            .get_or_insert_with(HashMap::new)
            .insert("ask-1".into(), tx);
        p.answer(&json!({"id": "ask-1", "allow": true, "reason": ""}));
        let d = rx.try_recv().expect("the verdict");
        assert_eq!(d.choice, "Approve");
        assert!(d.reason.is_empty());
        assert!(p
            .lock()
            .waiters
            .as_ref()
            .map(|w| w.is_empty())
            .unwrap_or(true));

        let (tx, rx) = mpsc::channel();
        p.lock()
            .waiters
            .get_or_insert_with(HashMap::new)
            .insert("ask-2".into(), tx);
        p.answer(&json!({"id": "ask-2", "allow": false, "reason": "nope"}));
        let d = rx.try_recv().expect("the verdict");
        assert_eq!(d.choice, "Deny");
        assert_eq!(d.reason, "nope");

        // a verdict with no id, or for an ask nobody waits on, is dropped
        p.answer(&json!({"allow": true}));
        p.answer(&json!({"id": "gone", "allow": true}));
    }

    #[test]
    fn a_set_ack_routes_to_its_caller_and_source_is_labeled() {
        let p = p();
        let (tx, rx) = mpsc::channel();
        p.lock()
            .set_waiters
            .get_or_insert_with(HashMap::new)
            .insert("set-1".into(), tx);
        p.answer_set(&json!({
            "id": "set-1", "ok": true, "mode": "danger-full-access", "source": "override"
        }));
        let o = rx.try_recv().expect("the acknowledgement");
        assert!(o.ok);
        assert_eq!(o.mode, Some(Mode::DangerFullAccess));
        assert_eq!(o.source.as_deref(), Some("override"));

        p.store_published(Mode::DangerFullAccess, Some("override".into()));
        assert_eq!(p.mode_source_label(), "/permissions override");
        p.store_published(Mode::WorkspaceWrite, Some("parent".into()));
        assert_eq!(p.mode_source_label(), "parent agent");
        set_bus_mode(&p, None);
        assert_eq!(p.mode_source_label(), "config default");
    }

    #[test]
    fn two_permission_instances_keep_separate_mode_waiters_and_subscriptions() {
        let a = p();
        let b = p();
        a.store_published(Mode::DangerFullAccess, Some("override".into()));
        b.store_published(Mode::Readonly, Some("config".into()));
        assert_eq!(a.effective(Mode::WorkspaceWrite), Mode::DangerFullAccess);
        assert_eq!(b.effective(Mode::WorkspaceWrite), Mode::Readonly);
        assert_eq!(a.mode_source_label(), "/permissions override");
        assert_eq!(b.mode_source_label(), "config default");

        let (tx, rx) = mpsc::channel();
        a.lock()
            .waiters
            .get_or_insert_with(HashMap::new)
            .insert("ask-1".into(), tx);
        // A verdict arriving on B must not answer A's waiter.
        b.answer(&json!({"id": "ask-1", "allow": true, "reason": ""}));
        assert!(rx.try_recv().is_err(), "B crossed A's waiter");
        a.answer(&json!({"id": "ask-1", "allow": true, "reason": ""}));
        assert!(rx.try_recv().is_ok());

        a.uninstall();
        assert_eq!(a.effective(Mode::WorkspaceWrite), Mode::WorkspaceWrite);
        assert_eq!(
            b.effective(Mode::WorkspaceWrite),
            Mode::Readonly,
            "A's uninstall cleared B's mode"
        );
    }
}
