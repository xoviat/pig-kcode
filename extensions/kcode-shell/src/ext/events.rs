//! The status events — how the other half of this Package (the agent
//! extension) observes this session's task busy state.
//!
//! Everything rides the Package's persistent link ([`crate::ext::link`]:
//! this extension is the CLIENT, the session's kcode-agent the SERVER, one
//! connection kept for the whole session), so both ends hear the events
//! with no bus, no protocol negotiation and no parent/child relationship:
//!
//! ```js
//! // receive: flips as they happen, plus the status asked for below
//! link.on('kcode-shell:status', (e) => setBusy(e.busy));
//! // request: ask for the current status (answered on the same channel)
//! link.emit('kcode-shell:status.request', {});
//! ```
//!
//! There are **two endpoints** because an emission carries no value — a
//! request can only be answered *as another event*:
//!
//! - **`kcode-shell:status`** (SEND — we emit): a busy/not-busy status as
//!   it changes, the session's initial status, and the answer to a
//!   request;
//! - **`kcode-shell:status.request`** (RECEIVE — we `on`): another
//!   extension asks for the current status; we answer on the send endpoint.
//!
//! One payload shape for all of them, read live from the registry so `busy`
//! and `running` always come from the same snapshot:
//!
//! ```json
//! {"event":"status","busy":true,"running":2,"session":"<id>",
//!  "cause":"flip"|"request"|"session-start","ts":"<rfc3339>"}
//! ```
//!
//! **The link never blocks this plugin.** Nothing here runs a host RPC on
//! a path the plugin owns: [`publish`] hands a reason to ONE emitter
//! thread (a mutex-guarded *latest-wins* slot — no queue — and a condvar)
//! and returns, and only that thread writes the line. So a task's
//! start/exit path, `session_start` and the request handler all cost a
//! couple of lock ops, whatever a foreign listener does. The price of
//! latest-wins is coalescing: two flips the emitter has not reached yet are
//! reported as the state they ended at — a status is a state, not a log, so
//! the newest value is the truthful answer either way.
//!
//! Like `dbg::trace`, an emission NEVER fails the caller: a transport
//! error is traced (`event_bus_emit_failed`) and the job that triggered it
//! is untouched.
//!
//! **Lifecycle.** `session_start` arms the emitter and registers the
//! receive endpoint; a re-install closes the previous endpoint FIRST (a
//! leaked handler would answer every request twice), and
//! `session_shutdown`'s [`uninstall`] removes every handler — the flip
//! listener and the receive endpoint — **drains** the emissions that are
//! pending or in flight (bounded — see [`uninstall`]), and only then
//! releases the retained `Context`.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use pig_sdk::Context;
use serde_json::{json, Value};

use crate::bg::registry::Registry;

/// The SEND endpoint: statuses as this session's busy state changes.
pub const STATUS_CHANNEL: &str = "kcode-shell:status";

/// The RECEIVE endpoint: "give me the current status" from another
/// extension, answered on [`STATUS_CHANNEL`].
pub const REQUEST_CHANNEL: &str = "kcode-shell:status.request";

/// `cause` values: a busy-state change, a reply to a request, the
/// session's initial status.
pub const CAUSE_FLIP: &str = "flip";
pub const CAUSE_REQUEST: &str = "request";
pub const CAUSE_SESSION_START: &str = "session-start";

/// The cause for a status pushed as soon as the agent link comes up: the
/// session-start emission may have raced the connect, and a subscriber on
/// the other side must not stay blind after a (re)connect.
pub const CAUSE_CONNECT: &str = "connect";

fn g<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The one payload shape every emission carries.
pub fn payload(busy: bool, running: usize, session: &str, cause: &str) -> Value {
    json!({
        "event": "status",
        "busy": busy,
        "running": running,
        "session": session,
        "cause": cause,
        "ts": crate::bg::dbg::now_rfc3339(),
    })
}

/// This session's current status, read live from its registry (one
/// snapshot: `busy` is derived from the same `running` list it reports).
pub fn current_for(registry: &Registry, ctx: &Context, cause: &str) -> Value {
    let (running, _, _) = registry.snapshot();
    payload(
        !running.is_empty(),
        running.len(),
        &ctx.get_session_id().unwrap_or_default(),
        cause,
    )
}

/// What the emitter thread runs for one emission — the ONLY place a host
/// RPC happens. `install` sets it (capturing the session's `Context`);
/// tests substitute a slow stand-in to prove the publish path never waits.
type Deliver = Arc<dyn Fn(&'static str) + Send + Sync>;

/// What the wiring needs from a registered receive endpoint: close it.
trait Endpoint: Send + 'static {
    fn close(self: Box<Self>);
}

/// A link subscription: the unsubscribe closure [`Link::on`] returned, as an
/// endpoint.
struct LinkEndpoint(Box<dyn FnOnce() + Send>);

impl Endpoint for LinkEndpoint {
    fn close(self: Box<Self>) {
        (self.0)()
    }
}

/// The hand-off: one pending emission (latest wins — no queue), whether the
/// bus is armed for this session, whether the emitter thread exists, and
/// whether a delivery is running right now.
struct Hand {
    pending: Option<&'static str>,
    armed: bool,
    started: bool,
    in_flight: bool,
}

/// One extension instance's status event publisher: its registry, link,
/// retained delivery context, request endpoint and emitter hand-off. Two
/// logical sessions sharing a cell process each own an `Events` and never
/// share task-status emissions or shutdown.
#[derive(Clone)]
pub struct Events {
    inner: Arc<EventsInner>,
}

struct EventsInner {
    registry: Registry,
    link: Option<Arc<crate::ext::link::Link>>,
    deliver: Mutex<Option<Deliver>>,
    request_sub: Mutex<Option<Box<dyn Endpoint>>>,
    hand: Mutex<Hand>,
    wake: Condvar,
    drain: Condvar,
}

impl Events {
    pub fn new(registry: Registry, link: Option<Arc<crate::ext::link::Link>>) -> Self {
        Events {
            inner: Arc::new(EventsInner {
                registry,
                link,
                deliver: Mutex::new(None),
                request_sub: Mutex::new(None),
                hand: Mutex::new(Hand {
                    pending: None,
                    armed: false,
                    started: false,
                    in_flight: false,
                }),
                wake: Condvar::new(),
                drain: Condvar::new(),
            }),
        }
    }

    fn lock_hand(&self) -> MutexGuard<'_, Hand> {
        g(&self.inner.hand)
    }

    fn lock_deliver(&self) -> MutexGuard<'_, Option<Deliver>> {
        g(&self.inner.deliver)
    }

    fn lock_request_sub(&self) -> MutexGuard<'_, Option<Box<dyn Endpoint>>> {
        g(&self.inner.request_sub)
    }

    /// Publish one status now that the agent link is connected.
    pub fn publish_on_connect(&self) {
        self.publish(CAUSE_CONNECT);
    }

    pub fn current(&self, ctx: &Context, cause: &str) -> Value {
        current_for(&self.inner.registry, ctx, cause)
    }

    /// Push the current status on [`STATUS_CHANNEL`] over this link. Never
    /// fails the caller — the trace is the only thing a transport failure
    /// costs (same contract as `dbg::trace`).
    pub fn emit(&self, ctx: &Context, cause: &str) {
        let data = self.current(ctx, cause);
        let outcome = match &self.inner.link {
            Some(link) => link.emit(STATUS_CHANNEL, data.clone()),
            None => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "the agent link is not configured",
            )),
        };
        let record = match outcome {
            Ok(()) => json!({
                "phase": "event_bus_status", "channel": STATUS_CHANNEL, "cause": cause,
                "busy": data["busy"], "running": data["running"], "session": data["session"]
            }),
            Err(e) => json!({
                "phase": "event_bus_emit_failed", "channel": STATUS_CHANNEL, "cause": cause,
                "err": e.to_string()
            }),
        };
        crate::bg::dbg::trace(record);
    }

    /// Close the currently registered receive endpoint, if any.
    fn close_request_endpoint(&self) {
        let old = self.lock_request_sub().take();
        if let Some(old) = old {
            old.close();
        }
    }

    fn replace_request_endpoint(&self, register: impl FnOnce() -> Option<Box<dyn Endpoint>>) {
        self.close_request_endpoint();
        if let Some(endpoint) = register() {
            *self.lock_request_sub() = Some(endpoint);
        }
    }

    /// Hand one emission to the emitter thread and return at once.
    pub fn publish(&self, cause: &'static str) {
        let deliverable = self.lock_deliver().is_some();
        {
            let mut hand = self.lock_hand();
            if !hand.armed || !deliverable {
                return;
            }
            hand.pending = Some(cause);
        }
        if self.claim_worker() {
            let inner = Arc::clone(&self.inner);
            std::thread::spawn(move || worker_loop(inner));
        }
        self.inner.wake.notify_one();
    }

    pub fn busy_listener(&self) -> crate::bg::status::BusyListener {
        let events = self.clone();
        Arc::new(move |_busy: bool| events.publish(CAUSE_FLIP))
    }

    pub fn on_request_endpoint(&self) -> Box<dyn FnOnce() + Send> {
        match &self.inner.link {
            Some(link) => {
                let events = self.clone();
                link.on(REQUEST_CHANNEL, move |_request| {
                    events.publish(CAUSE_REQUEST);
                })
            }
            None => Box::new(|| {}),
        }
    }

    /// Wire both endpoints for this session: arm the emitter with this
    /// session's `Context`, start it, register the receive endpoint, install
    /// the flip listener on this instance's registry, and publish one status.
    pub fn install(self: &Arc<Self>, ctx: &Context) {
        let session_ctx = ctx.clone();
        let this = Arc::clone(self);
        *self.lock_deliver() = Some(Arc::new(move |cause| this.emit(&session_ctx, cause)));
        let endpoint = self.clone();
        self.replace_request_endpoint(move || {
            Some(Box::new(LinkEndpoint(endpoint.on_request_endpoint())))
        });
        self.inner.registry.set_listener(Some(self.busy_listener()));
        self.lock_hand().armed = true;
        self.start_worker();
        self.publish(CAUSE_SESSION_START);
    }

    /// Disarm and drain this session's event bus (bounded).
    pub fn uninstall(&self) {
        self.uninstall_within(DRAIN_TIMEOUT);
    }

    pub fn uninstall_within(&self, timeout: Duration) {
        self.inner.registry.set_listener(None);
        self.close_request_endpoint();
        {
            self.lock_hand().armed = false;
            // Wake an idle worker so it observes the disarm and exits rather
            // than retaining this EventsInner forever.
            self.inner.wake.notify_all();
        }
        let drained = self.drain_emissions(timeout);
        *self.lock_deliver() = None;
        if !drained {
            crate::bg::dbg::trace(json!({
                "phase": "event_bus_drain_timeout", "timeout_ms": timeout.as_millis()
            }));
        }
    }

    fn drain_emissions(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut hand = self.lock_hand();
        loop {
            // Wait for pending/in-flight to drain AND for the worker to leave
            // its loop (`started = false`), so a following install starts
            // exactly one fresh worker and cannot race an exiting old one.
            if hand.pending.is_none() && !hand.in_flight && !hand.started {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (h, _) = self
                .inner
                .drain
                .wait_timeout(hand, deadline - now)
                .unwrap_or_else(|p| p.into_inner());
            hand = h;
        }
    }

    fn claim_worker(&self) -> bool {
        let mut hand = self.lock_hand();
        if hand.started {
            return false;
        }
        hand.started = true;
        true
    }

    fn start_worker(&self) {
        if self.claim_worker() {
            let inner = Arc::clone(&self.inner);
            std::thread::spawn(move || worker_loop(inner));
        }
    }
}

const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

fn worker_loop(inner: Arc<EventsInner>) {
    loop {
        let cause = {
            let mut hand = g(&inner.hand);
            loop {
                if let Some(cause) = hand.pending.take() {
                    hand.in_flight = true;
                    break cause;
                }
                if !hand.armed && !hand.in_flight {
                    // Disarmed and drained: exit and release the worker slot.
                    hand.started = false;
                    inner.drain.notify_all();
                    return;
                }
                hand = match inner.wake.wait(hand) {
                    Ok(h) => h,
                    Err(p) => p.into_inner(),
                };
            }
        };
        let deliver = g(&inner.deliver).clone();
        match deliver {
            Some(deliver) => {
                let panicked =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| deliver(cause)))
                        .is_err();
                if panicked {
                    crate::bg::dbg::trace(json!({
                        "phase": "event_bus_delivery_panicked", "cause": cause
                    }));
                }
            }
            None => {
                crate::bg::dbg::trace(json!({
                    "phase": "event_bus_delivery_dropped", "cause": cause
                }));
            }
        }
        g(&inner.hand).in_flight = false;
        inner.drain.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    fn new_events() -> Arc<Events> {
        Arc::new(Events::new(Registry::new(), None))
    }

    fn set_deliver(ev: &Events, deliver: Option<Deliver>) {
        *ev.lock_deliver() = deliver;
    }

    fn arm(ev: &Events, value: bool) {
        ev.lock_hand().armed = value;
    }

    fn wait_for(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn the_endpoints_are_the_documented_channels() {
        assert_eq!(STATUS_CHANNEL, "kcode-shell:status");
        assert_eq!(REQUEST_CHANNEL, "kcode-shell:status.request");
        assert_ne!(STATUS_CHANNEL, REQUEST_CHANNEL);
    }

    #[test]
    fn every_cause_carries_the_one_payload_shape() {
        for cause in [CAUSE_FLIP, CAUSE_REQUEST, CAUSE_SESSION_START] {
            let p = payload(true, 2, "sess-1", cause);
            assert_eq!(p["event"], "status", "{cause}");
            assert_eq!(p["busy"], true, "{cause}");
            assert_eq!(p["running"], 2, "{cause}");
            assert_eq!(p["session"], "sess-1", "{cause}");
            assert_eq!(p["cause"], cause, "{cause}");
            assert!(p["ts"].as_str().is_some_and(|ts| !ts.is_empty()));
        }
        let idle = payload(false, 0, "", CAUSE_SESSION_START);
        assert_eq!(idle["busy"], false);
        assert_eq!(idle["running"], 0);
        assert_eq!(idle["session"], "");
    }

    #[test]
    fn busy_is_derived_from_the_running_list() {
        let reg = Registry::new();
        let (running, _, _) = reg.snapshot();
        let p = payload(!running.is_empty(), running.len(), "sess", CAUSE_FLIP);
        assert_eq!(p["busy"], p["running"].as_u64().unwrap_or(0) > 0);
    }

    #[test]
    fn publish_returns_before_the_delivery_does() {
        let ev = new_events();
        let sink = Arc::new(Mutex::new(Vec::new()));
        set_deliver(
            &ev,
            Some(Arc::new({
                let sink = sink.clone();
                move |cause: &'static str| {
                    std::thread::sleep(Duration::from_millis(300));
                    sink.lock().unwrap().push(cause);
                }
            })),
        );
        arm(&ev, true);
        let started = Instant::now();
        ev.publish(CAUSE_FLIP);
        assert!(started.elapsed() < Duration::from_millis(100));
        wait_for("the delivery", || {
            sink.lock().unwrap().contains(&CAUSE_FLIP)
        });
    }

    #[test]
    fn pending_is_latest_wins_not_a_queue() {
        let ev = new_events();
        let (gate_tx, gate_rx) = mpsc::channel::<()>();
        let gate = Arc::new(Mutex::new(gate_rx));
        let (rec_tx, rec_rx) = mpsc::channel::<&'static str>();
        set_deliver(
            &ev,
            Some(Arc::new({
                let gate = gate.clone();
                move |cause| {
                    let _ = rec_tx.send(cause);
                    let _ = gate.lock().unwrap().recv();
                }
            })),
        );
        arm(&ev, true);
        ev.publish(CAUSE_SESSION_START);
        assert_eq!(
            rec_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            CAUSE_SESSION_START
        );
        ev.publish(CAUSE_FLIP);
        ev.publish(CAUSE_REQUEST);
        let _ = gate_tx.send(());
        assert_eq!(
            rec_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            CAUSE_REQUEST
        );
        assert!(rec_rx.recv_timeout(Duration::from_millis(150)).is_err());
        let _ = gate_tx.send(());
    }

    #[test]
    fn uninstall_drains_pending_and_in_flight_then_releases_the_context() {
        let ev = new_events();
        let gate_closed = Arc::new(AtomicBool::new(true));
        let (rec_tx, rec_rx) = mpsc::channel::<&'static str>();
        set_deliver(
            &ev,
            Some(Arc::new({
                let gate_closed = gate_closed.clone();
                move |cause| {
                    let _ = rec_tx.send(cause);
                    while gate_closed.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            })),
        );
        arm(&ev, true);
        ev.publish(CAUSE_SESSION_START);
        let first = rec_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(first, CAUSE_SESSION_START);
        ev.publish(CAUSE_FLIP);
        let releaser = {
            let gate_closed = gate_closed.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(150));
                gate_closed.store(false, Ordering::SeqCst);
            })
        };
        let started = Instant::now();
        ev.uninstall_within(Duration::from_secs(2));
        assert!(started.elapsed() < Duration::from_secs(2));
        releaser.join().unwrap();
        let mut got = vec![first];
        while let Ok(cause) = rec_rx.recv_timeout(Duration::from_millis(200)) {
            got.push(cause);
        }
        assert_eq!(got, vec![CAUSE_SESSION_START, CAUSE_FLIP]);
        assert!(ev.lock_deliver().is_none());
        ev.publish(CAUSE_REQUEST);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(ev.lock_hand().pending, None);
        assert!(!ev.lock_hand().in_flight);
    }

    #[test]
    fn uninstall_is_bounded_by_a_listener_that_never_returns() {
        let ev = new_events();
        let gate_closed = Arc::new(AtomicBool::new(true));
        let (rec_tx, rec_rx) = mpsc::channel::<&'static str>();
        set_deliver(
            &ev,
            Some(Arc::new({
                let gate_closed = gate_closed.clone();
                move |cause| {
                    let _ = rec_tx.send(cause);
                    while gate_closed.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            })),
        );
        arm(&ev, true);
        ev.publish(CAUSE_SESSION_START);
        assert_eq!(
            rec_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
            CAUSE_SESSION_START
        );
        let started = Instant::now();
        ev.uninstall_within(Duration::from_millis(250));
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(200));
        assert!(elapsed < Duration::from_secs(2));
        assert!(ev.lock_deliver().is_none());
        ev.publish(CAUSE_FLIP);
        gate_closed.store(false, Ordering::SeqCst);
        wait_for("the emitter to go idle", || !ev.lock_hand().in_flight);
        assert!(rec_rx.try_recv().is_err());
    }

    #[test]
    fn every_reinstall_and_uninstall_closes_the_previous_handler_once() {
        let ev = new_events();
        struct Counted(Arc<AtomicUsize>);
        impl Endpoint for Counted {
            fn close(self: Box<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let counted = || {
            let closes = Arc::new(AtomicUsize::new(0));
            (Counted(closes.clone()), closes)
        };
        let (first, first_closes) = counted();
        let (second, second_closes) = counted();
        ev.replace_request_endpoint(|| Some(Box::new(first)));
        assert_eq!(first_closes.load(Ordering::SeqCst), 0);
        ev.replace_request_endpoint(|| Some(Box::new(second)));
        assert_eq!(first_closes.load(Ordering::SeqCst), 1);
        assert_eq!(second_closes.load(Ordering::SeqCst), 0);
        ev.replace_request_endpoint(|| None);
        assert_eq!(second_closes.load(Ordering::SeqCst), 1);
        assert!(ev.lock_request_sub().is_none());
        ev.close_request_endpoint();
        ev.close_request_endpoint();
        assert_eq!(second_closes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn uninstall_exits_worker_and_reinstall_starts_one_fresh_worker() {
        let ev = new_events();
        let first = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let second = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        set_deliver(
            &ev,
            Some(Arc::new({
                let sink = first.clone();
                move |cause| sink.lock().unwrap().push(cause)
            })),
        );
        arm(&ev, true);
        ev.start_worker();
        ev.publish(CAUSE_SESSION_START);
        wait_for("first delivery", || {
            first.lock().unwrap().contains(&CAUSE_SESSION_START)
        });
        ev.uninstall();
        {
            let hand = ev.lock_hand();
            assert!(!hand.started, "worker must exit after uninstall");
            assert!(hand.pending.is_none());
            assert!(!hand.in_flight);
        }
        // Reinstall (same logical events instance): a fresh worker is claimed
        // and delivers to the new sink; the old worker does not run again.
        set_deliver(
            &ev,
            Some(Arc::new({
                let sink = second.clone();
                move |cause| sink.lock().unwrap().push(cause)
            })),
        );
        arm(&ev, true);
        ev.start_worker();
        ev.publish(CAUSE_REQUEST);
        wait_for("fresh worker delivery", || {
            second.lock().unwrap().contains(&CAUSE_REQUEST)
        });
        assert_eq!(first.lock().unwrap().len(), 1);
        ev.uninstall();
        assert!(!ev.lock_hand().started);
    }

    #[test]
    fn two_events_instances_keep_separate_status_and_deliveries() {
        let a = new_events();
        let b = new_events();
        let a_sink = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let b_sink = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        set_deliver(
            &a,
            Some(Arc::new({
                let sink = a_sink.clone();
                move |cause| sink.lock().unwrap().push(cause)
            })),
        );
        set_deliver(
            &b,
            Some(Arc::new({
                let sink = b_sink.clone();
                move |cause| sink.lock().unwrap().push(cause)
            })),
        );
        arm(&a, true);
        arm(&b, true);
        a.publish(CAUSE_FLIP);
        wait_for("A delivery", || {
            a_sink.lock().unwrap().contains(&CAUSE_FLIP)
        });
        assert!(b_sink.lock().unwrap().is_empty(), "A's event reached B");
        b.publish(CAUSE_REQUEST);
        wait_for("B delivery", || {
            b_sink.lock().unwrap().contains(&CAUSE_REQUEST)
        });
        assert!(!a_sink.lock().unwrap().contains(&CAUSE_REQUEST));
        a.uninstall();
        assert!(b.lock_hand().armed);
        assert!(b.lock_deliver().is_some());
        b.publish(CAUSE_SESSION_START);
        wait_for("B after A uninstall", || {
            b_sink.lock().unwrap().contains(&CAUSE_SESSION_START)
        });
    }
}
