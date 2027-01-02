//! Port of `internal/tools/commands.go` — the user-facing command surface:
//! `/permissions` show/switch, `/bg`, `/bg-tasks`.
//!
//! Documented divergence (post-E13): the Go `/sandbox` set-message said
//! "converging on the background thread; the next bash call waits for it" —
//! convergence is synchronous now, so the message reports the *converged*
//! epoch truthfully. Everything else keeps the reference wording.

use std::sync::Arc;

use crate::bg::{ui, Registry};
use crate::policy::Mode;
use crate::runner::converge::Engine;
use pig_sdk::{AutocompleteItem, CommandResult, Context};

use crate::ext::{permission::Permission, port::port_for, resolve::config_for};

/// One extension instance's command state.
pub struct CommandState {
    pub registry: Registry,
    pub engine: Arc<Engine>,
    pub permission: Arc<Permission>,
}

pub const SANDBOX_DESC: &str = "Show sandbox status (mode, writable set, env, epoch/convergence) or switch mode: /permissions read-only | workspace-write | danger-full-access";
pub const BG_DESC: &str = "Background the current foreground process";
pub const BG_TASKS_DESC: &str = "List background tasks";

/// `/permissions` argument completions: the modes matching the prefix.
pub fn sandbox_completions(argument_prefix: &str) -> Option<Vec<AutocompleteItem>> {
    let prefix = argument_prefix.trim();
    let items: Vec<AutocompleteItem> = crate::policy::SANDBOX_MODES
        .iter()
        .filter(|m| m.as_str().starts_with(prefix))
        .map(|m| AutocompleteItem {
            value: m.as_str().to_string(),
            label: Some(m.as_str().to_string()),
            description: None,
        })
        .collect();
    (!items.is_empty()).then_some(items)
}

fn join_modes() -> String {
    crate::policy::SANDBOX_MODES
        .iter()
        .map(|m| m.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// `/permissions` handler.
pub fn sandbox_handler(ctx: &Context, args: &str, state: &CommandState) -> CommandResult {
    let arg = args.trim();
    if arg.is_empty() {
        ctx.notify(&sandbox_status(ctx, state), "info");
        return CommandResult::Ok;
    }
    if !crate::policy::is_mode(arg) {
        ctx.notify(
            &format!(
                "permissions: unknown mode \"{arg}\". Available: {}",
                join_modes()
            ),
            "error",
        );
        return CommandResult::Ok;
    }
    // The agent extension owns the policy: ask it to install the root
    // override, wait for its ack, and let its broadcast update this shell too.
    // A child session is refused by its agent because its policy mirrors the
    // parent session.
    let requested = match arg {
        "read-only" => Mode::Readonly,
        "workspace-write" => Mode::WorkspaceWrite,
        _ => Mode::DangerFullAccess,
    };
    match state.permission.request_set(ctx, requested) {
        Ok((applied, _source)) => {
            let epoch = state.engine.set_mode(applied);
            ctx.notify(
                &format!(
                    "permissions: mode set to {applied} — epoch {epoch} converged; the next bash call runs under it."
                ),
                "info",
            );
        }
        Err(e) => ctx.notify(&format!("permissions: {e}"), "error"),
    }
    CommandResult::Ok
}

/// The status block: mode+source, runner, workspace, writable set, resolved
/// env, epoch/convergence, extras, shell. Read-only: shared state only.
pub fn sandbox_status(ctx: &Context, state: &CommandState) -> String {
    let cfg = config_for(ctx);
    let effective = state.permission.effective(cfg.mode);
    let source = state.permission.mode_source_label();
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!("sandbox mode: {effective} ({source})"));
    let runner_cfg = state.engine.runner_config();
    if effective == Mode::DangerFullAccess {
        lines.push("runner: bypassed (danger-full-access)".to_string());
    } else {
        lines.push(format!(
            "runner: {}",
            crate::runner::describe(
                crate::runner::select_for(&runner_cfg, cfg.probe_timeout_ms),
                effective
            )
        ));
    }
    let workspace = crate::policy::canonical(ctx.cwd());
    lines.push(format!("workspace: {workspace}"));
    let roots = crate::policy::writable_roots(effective, &workspace, &cfg.extra_writable_dirs);
    if !roots.is_empty() {
        lines.push(format!("writable set: {}", roots.join(" ; ")));
    } else {
        lines.push(format!(
            "writable set: (none for mode {effective} — writes allowed only where the OS ACL already permits)"
        ));
    }
    lines.push(format!("env: {}", Engine::env_summary()));
    lines.push(format!("convergence: {}", state.engine.status_line()));
    if !cfg.extra_writable_dirs.is_empty() {
        let suffix = if effective != Mode::WorkspaceWrite {
            format!(" (inactive: {effective})")
        } else {
            String::new()
        };
        lines.push(format!(
            "extra writable: {}{suffix}",
            cfg.extra_writable_dirs.join(", ")
        ));
    }
    if let Ok(shell) = crate::runner::shell::resolve_for(&runner_cfg.shell_path) {
        lines.push(format!("shell: {shell}"));
    }
    // Windows only (the `powershell` tool exists only there): which
    // PowerShell that tool resolved.
    #[cfg(windows)]
    {
        if let Ok(ps) = crate::runner::powershell::resolve() {
            lines.push(format!("powershell: {ps}"));
        }
    }
    lines.join("\n")
}

/// `/bg` handler: background the current foreground process.
pub fn bg_handler(ctx: &Context, _args: &str, state: &CommandState) -> CommandResult {
    ui::background_active_foreground(
        &state.registry,
        Some(&|msg: &str, level: &str| ctx.notify(msg, level)),
    );
    CommandResult::Ok
}

/// `/bg-tasks` handler: show the task list as a notification.
pub fn bg_tasks_handler(ctx: &Context, _args: &str, state: &CommandState) -> CommandResult {
    let reg = &state.registry;
    reg.set_notifier(port_for(ctx));
    ctx.notify(&ui::format_job_list(reg), "info");
    CommandResult::Ok
}
