//! Port of `internal/tools/resolve.go` — config plumbing and the
//! denial-first escalation resolution for the composed `bash` tool.

use std::sync::OnceLock;

use crate::bg::registry::Registry;
use crate::escalate::{DenialReasonPrompt, Request, Ui};
use crate::policy::{config, Mode};
use pig_sdk::Context;
use serde_json::Value;
use std::sync::Arc;

use crate::ext::port::port_for;

static CONFIG_HOME: OnceLock<String> = OnceLock::new();

fn home_fallback() -> String {
    std::env::var("USERPROFILE")
        .or_else(|_| std::env::var("HOME"))
        .unwrap_or_default()
}

/// `ctx.ConfigHome()` once per process (one host roundtrip), with the Go
/// fallback to the user home when the host cannot answer.
pub fn config_home(ctx: &Context) -> String {
    CONFIG_HOME
        .get_or_init(|| match ctx.config_home() {
            Ok(h) if !h.is_empty() => h,
            _ => home_fallback(),
        })
        .clone()
}

/// The process-cached sandbox config for this host — one choke point, so
/// every consumer (bash, `/permissions` status, session start) sees the same
/// roots the spawn will actually get.
pub fn config_for(ctx: &Context) -> config::Config {
    config::get(&config_home(ctx))
}

/// Pin the config root at session_start (before any tool call needs it) and
/// warm the config so its warnings surface at startup.
pub fn pin_config_home(home: String) {
    let _ = CONFIG_HOME.set(home);
    if let Some(h) = CONFIG_HOME.get() {
        let _ = config::get(h); // warm: load warnings surface at startup
    }
}

/// One call's effective mode + escalation bookkeeping.
#[derive(Debug, Clone)]
pub struct ResolvedCall {
    pub mode: Mode,
    /// Approved escalation applied to THIS call.
    pub escalated: bool,
    /// Denial-first gate dropped the fields.
    pub ignored_escalation: bool,
}

/// Resolve denial-first escalation for bash (subject=command): placeholder
/// normalize → pair validation → effective mode (`/permissions` override > the
/// mode the agent extension published > config default) → denial-ledger
/// gate → approval dialogue. Nothing runs when it returns an error
/// (fail-closed, nothing executed).
pub fn resolve_call(
    ctx: &Context,
    params: &Value,
    cfg: &config::Config,
    summary: &str,
) -> Result<ResolvedCall, String> {
    let req_raw = params.get("sandbox_permissions").and_then(Value::as_str);
    let (requested, req_present) = crate::escalate::normalize_value(req_raw);
    let just_raw = params.get("justification").and_then(Value::as_str);
    let (justification, just_present) = crate::escalate::normalize_value(just_raw);

    crate::escalate::validate_args(
        req_present.then_some(requested.as_str()),
        just_present.then_some(justification.as_str()),
    )?;

    let effective = crate::ext::permission::effective(cfg.mode);
    if !req_present {
        return Ok(ResolvedCall {
            mode: effective,
            escalated: false,
            ignored_escalation: false,
        });
    }

    // Denial-first hard gate: a strictly wider request needs an unconsumed
    // real denial of the same subject this session; otherwise the fields are
    // ignored and the call runs at the current mode.
    if crate::escalate::is_strictly_wider(effective, &requested) {
        let session_id = ctx.get_session_id().unwrap_or_default();
        if !crate::escalate::ledger::consume(&session_id, crate::escalate::ledger::Kind::Command) {
            return Ok(ResolvedCall {
                mode: effective,
                escalated: false,
                ignored_escalation: true,
            });
        }
    }

    let req = Request {
        requested_mode: requested,
        justification,
        effective_mode: effective,
        subject: "command".into(),
        summary: summary.to_string(),
    };
    let mode = crate::escalate::approve(&req, &ui_for(ctx, &req))?;
    Ok(ResolvedCall {
        mode,
        escalated: mode != effective,
        ignored_escalation: false,
    })
}

/// The approval channel for one call: the prompt originates in the agent
/// extension of this Package — the session that owns the UI — and this call
/// blocks on its verdict over the event bus. No answer by the deadline
/// fails closed (`approve` turns the error into "nothing was executed");
/// a session without a UI keeps the headless stub, which refuses at once.
fn ui_for(ctx: &Context, req: &Request) -> Ui {
    if !ctx.has_ui() {
        return Ui::headless();
    }
    let actx = ctx.clone();
    let requested = req.requested_mode.clone();
    let justification = req.justification.clone();
    let summary = truncate_runes(&req.summary, 500);
    Ui {
        has_ui: true,
        ask: Box::new(
            move |title: &str, _options: &[&str], _prompt: Option<&DenialReasonPrompt>| {
                crate::ext::permission::ask(&actx, title, &requested, &justification, &summary)
            },
        ),
    }
}

fn truncate_runes(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        s.chars().take(n).collect()
    }
}

/// Drop placeholder STRINGS ("null" / blank) from the escalation fields
/// before schema validation (the reference's `prepareArguments` hook:
/// strict-schema providers mark the optional fields required and models fill
/// them with the literal "null", which would otherwise hard-fail validation
/// on the enum).
pub fn strip_escalation_placeholders(params: Value) -> Result<Value, String> {
    let mut map = match params {
        Value::Object(m) => m,
        other => return Ok(other),
    };
    let mut did_copy = false;
    for key in ["sandbox_permissions", "justification"] {
        let placeholder = match map.get(key) {
            Some(Value::String(s)) => {
                let t = s.trim();
                t.is_empty() || t.eq_ignore_ascii_case("null")
            }
            _ => false,
        };
        if placeholder && !did_copy {
            did_copy = true;
        }
        if placeholder {
            map.remove(key);
        }
    }
    let _ = did_copy;
    Ok(Value::Object(map))
}

/// Post-call feedback the model needs: approval covers one call; ignored
/// fields were dropped by the denial gate.
pub fn escalation_notes(rc: &ResolvedCall) -> String {
    if rc.ignored_escalation {
        crate::escalate::ignored_marker(rc.mode)
    } else if rc.escalated {
        crate::escalate::applied_marker(rc.mode)
    } else {
        String::new()
    }
}

/// Convenience used by the tools: install this call's notifier (Go
/// `SetNotifier` on every tool call — the newest session drives
/// notifications).
pub fn install_notifier(ctx: &Context) -> Arc<dyn crate::bg::SdkPort> {
    let port = port_for(ctx);
    Registry::shared().set_notifier(port.clone());
    port
}
