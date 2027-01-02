//! The ext layer: registers everything the combined extension serves — the
//! composed `bash` tool (plus `powershell` on Windows), the three task
//! tools, the `/permissions`-family commands (with completions), Ctrl+Shift+B,
//! the `<task-notification>` renderer, steering auto-background, and
//! session lifecycle (port of `extension.go`).

pub mod bash;
pub mod commands;
pub mod events;
pub mod link;
pub mod permission;
pub mod port;
pub mod resolve;
pub mod tasks;

use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use crate::bg::registry::Registry;
use crate::runner::converge::{Engine, State as ConvergeState};
use pig_sdk::{CommandResult, Extension};
use serde_json::Value;

use port::port_for;

/// The shared one-line renderer for both notification types: `● summary`
/// truncated to `width`, read from `details.summary` with the raw content
/// as fallback.
fn summary_line(message: Value, width: u32) -> Result<Vec<String>, String> {
    let mut summary = message
        .pointer("/details/summary")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(String::from);
    if summary.is_none() {
        summary = message
            .get("content")
            .and_then(Value::as_str)
            .map(String::from);
    }
    let mut line = format!("● {}", summary.unwrap_or_default());
    if width > 0 {
        let w = width as usize;
        if line.chars().count() > w {
            let head: String = line.chars().take(w.saturating_sub(1)).collect();
            line = format!("{head}…");
        }
    }
    Ok(vec![line])
}

/// Build the factory's extension (E7 scaffold pattern: no `main` — pig
/// drives `Extension::run`).
pub fn build() -> Extension {
    let mut ext = Extension::new("kcode-shell");

    // One extension instance's coherent, session-instance-local state. PiG
    // gh-839 can run several logical sessions' extension instances in one
    // cell process: none of the registry, link, permission/engine or event
    // state below may be static.
    let registry = Registry::new();
    let engine = Arc::new(Engine::new());
    let link = Arc::new(link::Link::new());
    let active_session: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    {
        // Deadline-checkpoint stop-all: the Go child runtime sends an event on
        // this instance's link; the handler kills only this instance's jobs
        // and only while the event names the current logical session.
        let stop_registry = registry.clone();
        let stop_session = Arc::clone(&active_session);
        let stop_link = Arc::clone(&link);
        let _ = link.on(tasks::TASK_STOP_ALL_CHANNEL, move |data| {
            tasks::handle_stop_all_event(&stop_registry, &stop_session, &stop_link, data);
        });
    }
    let permission = Arc::new(permission::Permission::new(
        Some(Arc::clone(&link)),
        Some(Arc::clone(&engine)),
    ));
    let events = Arc::new(events::Events::new(
        registry.clone(),
        Some(Arc::clone(&link)),
    ));
    {
        let events = Arc::clone(&events);
        let permission = Arc::clone(&permission);
        link.add_connected_hook(Arc::new(move || {
            events.publish_on_connect();
            permission.request_mode();
        }));
    }
    let command_state = Arc::new(commands::CommandState {
        registry: registry.clone(),
        engine: Arc::clone(&engine),
        permission: Arc::clone(&permission),
    });

    // ── Tools ────────────────────────────────────────────────────────
    // Same-name registration replaces the earlier definition in place (host
    // Map.set semantics) — `bash` is occupied by this composed definition,
    // so no unconfined built-in bash can be reached.
    ext.register_tool(bash::bash_definition_with(
        registry.clone(),
        Arc::clone(&engine),
        Arc::clone(&permission),
    ));
    // Windows only: the `powershell` tool shares bash's options, guidelines
    // and execute path, minus `run_in_wsl` (see `bash::Flavor`).
    #[cfg(windows)]
    ext.register_tool(bash::powershell_definition_with(
        registry.clone(),
        Arc::clone(&engine),
        Arc::clone(&permission),
    ));
    ext.register_tool(tasks::bg_list_definition_with(registry.clone()));
    ext.register_tool(tasks::bg_output_definition_with(registry.clone()));
    ext.register_tool(tasks::bg_stop_definition_with(registry.clone()));

    // ── Commands / completions ───────────────────────────────────────
    {
        let state = Arc::clone(&command_state);
        ext.command("permissions", commands::SANDBOX_DESC, move |ctx, args| {
            commands::sandbox_handler(ctx, args, &state)
        });
    }
    ext.command_argument_completions("permissions", commands::sandbox_completions);
    {
        let state = Arc::clone(&command_state);
        ext.command("bg", commands::BG_DESC, move |ctx, args| {
            commands::bg_handler(ctx, args, &state)
        });
    }
    {
        let state = Arc::clone(&command_state);
        ext.command("bg-tasks", commands::BG_TASKS_DESC, move |ctx, args| {
            commands::bg_tasks_handler(ctx, args, &state)
        });
    }

    // Ctrl+Shift+B (Ctrl+B itself is the editor's cursor-left and must not
    // be claimed).
    let shortcut_registry = registry.clone();
    ext.shortcut(
        "ctrl+shift+b",
        "Background the current foreground process",
        move |ctx| {
            crate::bg::ui::background_active_foreground(
                &shortcut_registry,
                Some(&|msg: &str, level: &str| ctx.notify(msg, level)),
            );
            CommandResult::Ok
        },
    );

    // <task-notification> and <task-hung-notification> render as one line:
    // ● summary.
    ext.message_renderer(
        crate::bg::notify::TASK_NOTIFICATION_CUSTOM_TYPE,
        |_ctx, message: Value, _options, width| summary_line(message, width),
    );
    ext.message_renderer(
        crate::bg::notify::TASK_HUNG_NOTIFICATION_CUSTOM_TYPE,
        |_ctx, message: Value, _options, width| summary_line(message, width),
    );

    // ── Steering auto-background ─────────────────────────────────────
    // A steering message (Enter mid-stream) pauses every running foreground
    // command so the message is delivered at the natural turn boundary
    // instead of queueing behind a long command. Deliberately NOT an abort:
    // aborting would kill the very process we are backgrounding.
    let input_registry = registry.clone();
    let _ = ext.on_event("input", move |_ctx, data: &mut Value| {
        let behavior = data
            .get("streamingBehavior")
            .and_then(Value::as_str)
            .unwrap_or("");
        let deliver_as = data.get("deliverAs").and_then(Value::as_str).unwrap_or("");
        if behavior == "steer" || deliver_as == "steer" {
            crate::bg::ui::pause_all_foreground(
                &input_registry,
                crate::bg::BackgroundReason::Steer,
            );
        }
        None
    });

    // ── Session lifecycle ────────────────────────────────────────────
    let start_registry = registry.clone();
    let start_engine = Arc::clone(&engine);
    let start_permission = Arc::clone(&permission);
    let start_events = Arc::clone(&events);
    let start_link = Arc::clone(&link);
    let start_session = Arc::clone(&active_session);
    let _ = ext.on_event("session_start", move |ctx, _data: &mut Value| {
        let reg = &start_registry;
        *start_session.lock().unwrap_or_else(|e| e.into_inner()) =
            ctx.get_session_id().unwrap_or_default();
        reg.set_notifier(port_for(ctx));
        crate::bg::registry::sweep_stale_logs(SystemTime::now());
        // …and the long-command payload scripts (same 24 h window): a
        // script whose extension died before its exit hook could run is
        // swept here, not only when the next long command converts.
        crate::runner::payload::sweep_stale_scripts();
        if let Ok(home) = ctx.config_home() {
            if !home.is_empty() {
                resolve::pin_config_home(home);
            }
        }
        // The configured bash: settings' shellPath wins over every fallback
        // (pi core's documented resolution order), so the host's configured
        // shell runs commands — on Windows the WSL launcher is refused with
        // its own error, and Git Bash is what is tested there (shell.rs).
        let configured = ctx
            .get_settings()
            .ok()
            .and_then(|s| s.get("shellPath").and_then(Value::as_str).map(String::from))
            .unwrap_or_default();

        // Userland applets on the child PATH (E3-bis gap): settings'
        // `userlandDir` names a busybox-applet dir (sed/grep/awk/…), prepended
        // in both confined and bare spawns — the applets supply the tools a
        // bare-bones shell has no built-in for. Fallback when the setting
        // is absent: `<configHome>/agent/userland` if it exists (drop-in dir,
        // no settings edit needed). Both seams feed crate::runner::request's PATH
        // prepend (seam: settings `userlandDir` or <configHome>/agent/userland).
        let settings_userland = ctx.get_settings().ok().and_then(|s| {
            s.get("userlandDir")
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
                .map(String::from)
        });
        let userland = settings_userland.or_else(|| {
            let p = std::path::Path::new(&resolve::config_home(ctx))
                .join("agent")
                .join("userland");
            p.is_dir().then(|| p.to_string_lossy().into_owned())
        });

        // Agent helpers on the child PATH: `<agentDir>/bin` from the
        // extension API (host_info `agentDir`) holds PiG's downloaded
        // `rg`/`fd`, which the host PATH does not carry — prepended in both
        // spawn paths so shell commands resolve them. No existence gate:
        // helpers download lazily, after session start.
        let helpers = pig_sdk::get_agent_dir()
            .ok()
            .map(|d| {
                std::path::Path::new(&d)
                    .join("bin")
                    .to_string_lossy()
                    .into_owned()
            })
            .unwrap_or_default();
        start_engine.set_runner_config(crate::runner::RunnerConfig {
            shell_path: configured,
            userland_dir: userland.unwrap_or_default(),
            helpers_dir: helpers,
        });
        // The agent extension owns permissions: the mode every spawn runs
        // under and every escalation prompt belong to it, and they travel
        // over the Package's link (permission.rs over ext/link.rs). The
        // link's connection event requests one snapshot, and the agent
        // publishes subsequent mode changes.
        start_permission.install(ctx);
        // CONVERGENCE: synchronous now — initial epoch = startup policy state
        // (there is no background thread to spawn; only bash binds, and the
        // bind is a `stat` inside the call's duration).
        let cfg = resolve::config_for(ctx);
        start_engine.reset();
        start_engine.start(ConvergeState {
            mode: start_permission.effective(cfg.mode),
            workspace: crate::policy::canonical(ctx.cwd()),
            temp: std::env::temp_dir().to_string_lossy().into_owned(),
            extras: cfg.extra_writable_dirs,
        });
        crate::bg::lifecycle::render_status_pill(reg);
        // ── The status events over the Package's link ───────────────
        start_events.install(ctx);
        // The link itself: its supervisor dials this session's kcode-agent
        // (750ms after start, then every 15s while disconnected) and
        // reconnects after later disconnects. Started AFTER the emitter is
        // armed so the connect's own status lands.
        start_link.start(ctx.get_session_id().unwrap_or_default());
        // Diagnostic marker: the start handler ran to completion. If this
        // extension's runner later dies without a `session_shutdown`, this
        // line is the last thing it wrote and bounds the death window.
        crate::bg::dbg::trace(serde_json::json!({
            "phase": "ext_session_start_done",
            "session": ctx.get_session_id().unwrap_or_default(),
            "pid": std::process::id()
        }));
        None
    });

    let stop_registry = registry.clone();
    let stop_permission = Arc::clone(&permission);
    let stop_events = Arc::clone(&events);
    let stop_link = Arc::clone(&link);
    let stop_session = Arc::clone(&active_session);
    let _ = ext.on_event("session_shutdown", move |ctx, _data: &mut Value| {
        let reg = &stop_registry;
        // Kill ALL running tasks on ANY shutdown reason so no orphans
        // outlive the session; the registry is this extension instance's own.
        crate::bg::lifecycle::terminate_all_running(reg, "session_shutdown");
        // The permission bridge goes down with the session: its
        // subscriptions are released, the published mode is forgotten, and
        // every ask still waiting fails closed through its disconnected
        // channel.
        stop_permission.uninstall();
        // The emitter goes down AFTER the kill loop above so the final
        // flips (busy → not busy) are still pushed to whoever is listening.
        stop_events.uninstall();
        // The link closes last: every subscription above is already
        // released, so nothing else writes to it.
        stop_link.stop();
        stop_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        // Release this generation's jobs/context so a replacement session
        // sharing the extension instance starts clean.
        reg.clear();
        crate::bg::dbg::trace(serde_json::json!({
            "phase": "ext_session_shutdown_done",
            "session": ctx.get_session_id().unwrap_or_default(),
            "pid": std::process::id()
        }));
        None
    });

    ext
}
