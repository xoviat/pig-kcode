//! Port of `internal/tools/tasks.go` — the three task-management tools
//! (parity with pi-bg-tasks' tools-tasks.ts).

use crate::bg::registry::{Job, Registry};
use crate::bg::{lifecycle, output, ui};
use crate::ext::link::Link;
use pig_sdk::Context;
use pig_sdk::{ToolDefinition, ToolResult};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use crate::ext::port::port_for;

fn meta_lines(j: &Job) -> Vec<String> {
    let mut lines = vec![
        format!("Task: {}", j.id),
        format!("Status: {}", j.status()),
        format!("Command: {}", j.command),
        format!("Log: {}", j.log_path),
    ];
    if let Some(code) = j.exit_code() {
        lines[1] = format!("Status: {} (exit code {code})", j.status());
    }
    let stop = j.stop_reason();
    if !stop.is_empty() {
        lines.push(format!("Stop reason: {stop}"));
    }
    lines
}

fn find_job(
    ctx: &Context,
    reg: &Registry,
    params: &serde_json::Value,
) -> Result<Arc<Job>, ToolResult> {
    reg.set_notifier(port_for(ctx));
    let task_id = params.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
    reg.find_job(task_id).ok_or_else(|| {
        ToolResult::Error(format!(
            "Unknown task: {task_id}. Use bg_list to see running and recent tasks."
        ))
    })
}

/// Lists running tasks first, then recent finished ones.
pub fn bg_list_definition() -> ToolDefinition {
    bg_list_definition_with(Registry::shared().clone())
}

pub fn bg_list_definition_with(registry: Registry) -> ToolDefinition {
    let mut def = ToolDefinition::new(
        "bg_list",
        "Background Task List",
        "List background tasks: running tasks first, then recently finished ones. Returns task IDs for use with bg_output and bg_stop.",
        json!({"type": "object", "properties": {}}),
        move |ctx, _params: serde_json::Value| {
            let reg = &registry;
            reg.set_notifier(port_for(ctx));
            reg.sweep_notified_terminal();
            lifecycle::render_status_pill(reg);
            ToolResult::Text(ui::format_job_list(reg))
        },
    );
    def.prompt_snippet = Some("List background tasks and their status".into());
    def
}

/// Reads a task's meta + bounded log tail (non-blocking).
pub fn bg_output_definition() -> ToolDefinition {
    bg_output_definition_with(Registry::shared().clone())
}

pub fn bg_output_definition_with(registry: Registry) -> ToolDefinition {
    let mut def = ToolDefinition::new(
        "bg_output",
        "Background Task Output",
        "Read a background task's output. Non-blocking: returns the task's meta info, a tail preview of its log, and the log path. Use the Read tool to page through the full log file for more.",
        json!({
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Task ID (from bash run_in_background or bg_list)"}
            }
        }),
        move |ctx, params: serde_json::Value| match find_job(ctx, &registry, &params) {
            Err(e) => e,
            Ok(j) => {
                let reg = &registry;
                reg.latch_terminal(&j);
                lifecycle::render_status_pill(reg);
                let tail = output::strip_ansi(&output::read_bounded_tail(
                    &j.log_path,
                    crate::bg::TASK_OUTPUT_TAIL_CHARS as i64,
                ));
                let mut b = String::new();
                for l in meta_lines(&j) {
                    b.push_str(&l);
                    b.push('\n');
                }
                b.push_str("\n--- output tail (last 32 KiB) ---\n");
                b.push_str(&tail);
                b.push_str(&format!(
                    "\n\nFull log: {} (use the Read tool with offset/limit to page through it)",
                    j.log_path
                ));
                ToolResult::Text(b)
            }
        },
    );
    def.prompt_snippet = Some("Read a background task's output tail".into());
    def
}

/// Stops a task: job-object terminate (Windows — no SIGTERM exists),
/// bounded wait for the real death, final status returned.
pub fn bg_stop_definition() -> ToolDefinition {
    bg_stop_definition_with(Registry::shared().clone())
}

pub fn bg_stop_definition_with(registry: Registry) -> ToolDefinition {
    let mut def = ToolDefinition::new(
        "bg_stop",
        "Background Task Stop",
        "Stop a running background task: Job-object terminate on Windows (kills the whole tree). Returns the final status.",
        json!({
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Task ID (from bash run_in_background or bg_list)"},
                "reason": {"type": "string", "description": "Why the task is being stopped"}
            }
        }),
        move |ctx, params: serde_json::Value| match find_job(ctx, &registry, &params) {
            Err(e) => e,
            Ok(j) => {
                let reg = &registry;
                let reason = params.get("reason").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let mut b = String::new();
                let write_meta = |b: &mut String| {
                    for l in meta_lines(&j) {
                        b.push_str(&l);
                        b.push('\n');
                    }
                };
                if j.is_terminal() {
                    reg.latch_terminal(&j);
                    lifecycle::render_status_pill(reg);
                    write_meta(&mut b);
                    b.push_str(&format!("\nTask {} already {}.", j.id, j.status()));
                    return ToolResult::Text(b);
                }
                // Latch BEFORE the kill so the exit handler's notification is
                // suppressed: a deliberate stop is cleanup the agent knows about.
                let gone = lifecycle::terminate_job_silently(reg, &j, &reason);
                // Bounded wait for the actual death so we return the real outcome.
                let _ = gone.recv_timeout(std::time::Duration::from_secs(
                    crate::bg::KILL_GRACE_SECS + 1,
                ));
                lifecycle::render_status_pill(reg);
                write_meta(&mut b);
                b.push_str(&format!(
                    "\nTask {} stopped (Job-object terminate — whole tree).",
                    j.id
                ));
                ToolResult::Text(b)
            }
        },
    );
    def.prompt_snippet = Some("Stop a running background task".into());
    def
}

/// Incoming deadline-checkpoint event: Go's child runtime asks this shell
/// extension to terminate every job belonging to the logical child session.
pub(crate) const TASK_STOP_ALL_CHANNEL: &str = "kcode-shell:tasks.stop-all";
pub(crate) const TASK_STOP_ALL_DONE_CHANNEL: &str = "kcode-shell:tasks.stop-all.done";

/// Handle one stop-all event for this extension instance. The active session id
/// and this instance's registry fence stale events: an event from a previous
/// generation is ignored, and only this instance's jobs can be killed. The ack
/// carries the same logical session and request id so the Go side can match it.
pub(crate) fn handle_stop_all_event(
    registry: &Registry,
    active_session: &Mutex<String>,
    link: &Link,
    data: &Value,
) {
    let current = active_session
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let event_session = data.get("session").and_then(Value::as_str).unwrap_or("");
    if current.is_empty() || (!event_session.is_empty() && current != event_session) {
        return;
    }
    let request_id = data
        .get("requestId")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let stopped = lifecycle::terminate_all_running(registry, "deadline_checkpoint");
    let _ = link.emit(
        TASK_STOP_ALL_DONE_CHANNEL,
        json!({
            "session": current,
            "requestId": request_id,
            "stopped": stopped,
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bg::handle::{Exit, Handle};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    struct TestHandle {
        killed: AtomicBool,
    }

    impl TestHandle {
        fn new() -> Arc<Self> {
            Arc::new(TestHandle {
                killed: AtomicBool::new(false),
            })
        }
    }

    impl Handle for TestHandle {
        fn pid(&self) -> u32 {
            0
        }
        fn kill(&self) {
            self.killed.store(true, Ordering::SeqCst);
        }
        fn wait(&self) -> Exit {
            Exit::killed(1)
        }
        fn try_wait(&self) -> Option<Exit> {
            None
        }
        fn wait_timeout(&self, _timeout: Duration) -> Option<Exit> {
            Some(Exit::killed(1))
        }
    }

    fn add_job(reg: &Registry, id: &str, handle: Arc<TestHandle>) -> Arc<Job> {
        let slot = reg.reserve_job_slot().expect("slot");
        reg.new_running_job_reserved(
            slot,
            id,
            "sleep 99",
            Some(handle),
            "/tmp/test.log",
            "tc",
            id,
            true,
        )
    }

    #[test]
    fn stop_all_event_kills_only_this_instance_and_current_session() {
        let reg_a = Registry::new();
        let reg_b = Registry::new();
        let handle_a = TestHandle::new();
        let handle_b = TestHandle::new();
        let job_a = add_job(&reg_a, "bash-a", handle_a.clone());
        let job_b = add_job(&reg_b, "bash-b", handle_b.clone());
        let active = Mutex::new("child-a".to_string());
        let link = Link::new();
        handle_stop_all_event(
            &reg_a,
            &active,
            &link,
            &json!({"session": "child-a", "requestId": "req-1"}),
        );
        assert!(job_a.is_terminal(), "A's job was not terminated");
        assert!(
            handle_a.killed.load(Ordering::SeqCst),
            "A's handle was not killed"
        );
        assert!(!job_b.is_terminal(), "B's instance was killed by A's event");
        assert!(!handle_b.killed.load(Ordering::SeqCst));

        // A stale event from a replaced generation must not kill the new
        // session's jobs in the same extension instance.
        let handle_new = TestHandle::new();
        let job_new = add_job(&reg_a, "bash-new", handle_new.clone());
        *active.lock().unwrap() = "child-new".to_string();
        handle_stop_all_event(
            &reg_a,
            &active,
            &link,
            &json!({"session": "child-a", "requestId": "req-old"}),
        );
        assert!(
            !job_new.is_terminal(),
            "stale event killed the replacement session's job"
        );
        assert!(!handle_new.killed.load(Ordering::SeqCst));
        assert!(!job_b.is_terminal());
    }
}
