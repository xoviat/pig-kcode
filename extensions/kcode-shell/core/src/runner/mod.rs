//! MXC wrapper (plan §4/§5) — the only MXC-aware crate:
//! - [`shell`]: `shellPath` resolution (settings win over PATH/standard
//!   locations) — plus what a Windows candidate must NOT be (the WSL
//!   launcher is refused with its own error) and the minimum Git Bash this
//!   extension is tested with ([`shell::MIN_GIT_BASH_VERSION`], named in
//!   the exhausted-startup-retry failure rather than gated up front);
//! - [`request`]: `ContainerRequest` build from the converged policy
//!   (filesystem grants, network posture, UI, env, cwd, command-line
//!   quoting);
//! - [`proc`] : one spawn — confined through `mxc_sdk::v1::spawn`, bare
//!   (`danger-full-access`) through `std::process` + a tree-kill handle
//!   (KILL_ON_JOB_CLOSE job object on Windows, process group on Unix) —
//!   implementing [`crate::bg::Handle`];
//! - [`payload`]: long-command payload scripts (the shared
//!   `bash <file>` / `powershell … -File <file>` fallback past the
//!   Windows/Linux command-line ceilings, `Spec.cleanup` ownership, the
//!   read-only grant);
//! - [`powershell`]: PowerShell resolution for the Windows-only
//!   `powershell` tool (candidate order, flags, exit-code shim) — the
//!   counterpart of [`shell`] for bash;
//! - [`creds`]: `GH_TOKEN` pass-through for workspace-write spawns (the
//!   gh-CLI fix — wincred is blocked in-container);
//! - [`converge`]: the epoch engine — one background
//!   thread, bind/wait, causal fail-closed, collapse on rapid flips.

pub mod converge;
pub mod creds;
pub mod payload;
pub mod powershell;
pub mod proc;
pub mod request;
pub mod shell;

use crate::policy::Mode;

/// Per-extension-instance runner configuration resolved at session_start from
/// this session's settings/cwd. Passed through a launch so two logical
/// sessions sharing a cell never overwrite each other's shellPath, userlandDir
/// or agent helper PATH.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunnerConfig {
    pub shell_path: String,
    pub userland_dir: String,
    pub helpers_dir: String,
}

/// Names a runner backend (Go `runner.Kind` — kept verbatim for `/sandbox`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    WindowsAcl,
    /// mxc's native backend on Unix: Bubblewrap on Linux, Seatbelt on macOS
    /// (mxc `Containment::Process` resolves per host OS).
    Posix,
    Unavailable,
}

impl Kind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::WindowsAcl => "windows-acl",
            Kind::Posix => {
                if cfg!(target_os = "linux") {
                    "bwrap"
                } else if cfg!(target_os = "macos") {
                    "seatbelt"
                } else {
                    "posix"
                }
            }
            Kind::Unavailable => "unavailable",
        }
    }
}

/// `windows-acl`/`bwrap`/`seatbelt` are always "partial" (structural gaps:
/// NTFS hard-link aliasing, unconfined reads, standing grants) — honest docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enforcement {
    Full,
    Partial,
}

impl Enforcement {
    pub fn as_str(&self) -> &'static str {
        match self {
            Enforcement::Full => "full",
            Enforcement::Partial => "partial",
        }
    }
}

/// The verdict (cached per process).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Selected {
    pub kind: Kind,
    pub enforcement: Enforcement,
}

/// Fail-closed error: the command must never run bare.
#[derive(Debug)]
pub struct ErrUnavailable {
    pub detail: String,
}

impl std::fmt::Display for ErrUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.detail.is_empty() {
            write!(
                f,
                "SANDBOX_UNAVAILABLE: sandbox runner failed before the command ran: {}",
                self.detail
            )
        } else {
            write!(
                f,
                "SANDBOX_UNAVAILABLE: no usable sandbox runner on this host; the command was NOT \
                 executed. Set mode \"danger-full-access\" explicitly to run unconfined."
            )
        }
    }
}

impl std::error::Error for ErrUnavailable {}

/// Shell could not be resolved (parity message). Windows names the
/// candidates and points at Git Bash — the shell this extension is tested
/// with there — without gating on it up front.
#[cfg(windows)]
pub const ERR_SHELL_UNAVAILABLE: &str = "bash shell could not be resolved (shellPath, then the \
         standard Git for Windows locations, then PATH) — Git for Windows' Git Bash is the tested \
         and supported shell on Windows: install it from https://gitforwindows.org/";
#[cfg(not(windows))]
pub const ERR_SHELL_UNAVAILABLE: &str =
    "bash shell could not be resolved (shellPath, then PATH, then the standard shell locations)";

fn chain_verdict_for(configured_shell_path: &str) -> Selected {
    // Availability is "resolve a shell" on every platform (resolveability,
    // never spawn). Confinement itself is mxc's per-host `Containment::Process`
    // selection — ProcessContainer (Windows), Bubblewrap (Linux), Seatbelt
    // (macOS) — and if the host lacks the backend (e.g. `bwrap` off PATH) the
    // spawn fails with the backend's real cause, fail-closed.
    if shell::resolve_for(configured_shell_path).is_err() {
        return Selected {
            kind: Kind::Unavailable,
            enforcement: Enforcement::Full,
        };
    }
    if cfg!(windows) {
        Selected {
            kind: Kind::WindowsAcl,
            enforcement: Enforcement::Partial,
        }
    } else {
        Selected {
            kind: Kind::Posix,
            enforcement: Enforcement::Partial,
        }
    }
}

/// Resolve the runner chain for one session's runner config (availability
/// checks only — "resolveability, never spawn"). Executable resolution itself
/// is cached by configured shellPath input; the verdict is not pinned to the
/// first process-wide answer, so one bad shellPath cannot poison siblings.
pub fn select_for(config: &RunnerConfig, _probe_timeout_ms: i32) -> Selected {
    chain_verdict_for(&config.shell_path)
}

/// Selection with no configured shellPath or helper directories.
pub fn select(probe_timeout_ms: i32) -> Selected {
    select_for(&RunnerConfig::default(), probe_timeout_ms)
}

#[cfg(test)]
pub fn reset_select_cache_for_test() {}

/// Renders the `/sandbox` "runner:" line.
pub fn describe(sel: Selected, effective: Mode) -> String {
    if effective == Mode::DangerFullAccess {
        return "bypassed (danger-full-access)".to_string();
    }
    if sel.kind == Kind::Unavailable {
        return "unavailable (fail-closed: confined commands will be refused; no usable runner on this host)"
            .to_string();
    }
    format!(
        "{} ({} enforcement)",
        sel.kind.as_str(),
        sel.enforcement.as_str()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_lines_match_go() {
        let sel = Selected {
            kind: Kind::WindowsAcl,
            enforcement: Enforcement::Partial,
        };
        assert_eq!(
            describe(sel, Mode::Readonly),
            "windows-acl (partial enforcement)"
        );
        assert_eq!(
            describe(sel, Mode::DangerFullAccess),
            "bypassed (danger-full-access)"
        );
        let down = Selected {
            kind: Kind::Unavailable,
            enforcement: Enforcement::Full,
        };
        assert!(describe(down, Mode::WorkspaceWrite).starts_with("unavailable (fail-closed"));
        assert!(describe(down, Mode::DangerFullAccess) == "bypassed (danger-full-access)");
    }

    #[test]
    fn err_unavailable_wording() {
        let e = ErrUnavailable {
            detail: String::new(),
        };
        assert!(e
            .to_string()
            .starts_with("SANDBOX_UNAVAILABLE: no usable sandbox runner"));
        let e = ErrUnavailable {
            detail: "shell missing".into(),
        };
        assert_eq!(
            e.to_string(),
            "SANDBOX_UNAVAILABLE: sandbox runner failed before the command ran: shell missing"
        );
    }

    #[test]
    fn kind_names_follow_the_host_backend() {
        // /sandbox renders the backend that actually confines on this OS.
        if cfg!(target_os = "linux") {
            assert_eq!(Kind::Posix.as_str(), "bwrap");
        } else if cfg!(target_os = "macos") {
            assert_eq!(Kind::Posix.as_str(), "seatbelt");
        } else {
            assert_eq!(Kind::Posix.as_str(), "posix");
        }
        assert_eq!(Kind::WindowsAcl.as_str(), "windows-acl");
        assert_eq!(Kind::Unavailable.as_str(), "unavailable");
    }

    #[test]
    fn engine_instances_keep_their_own_runner_config() {
        let a = converge::Engine::new();
        let b = converge::Engine::new();
        let cfg_a = RunnerConfig {
            shell_path: "C:/shells/a/bash.exe".to_string(),
            userland_dir: "C:/userland/a".to_string(),
            helpers_dir: "C:/helpers/a".to_string(),
        };
        let cfg_b = RunnerConfig {
            shell_path: "C:/shells/b/bash.exe".to_string(),
            userland_dir: "C:/userland/b".to_string(),
            helpers_dir: "C:/helpers/b".to_string(),
        };
        a.set_runner_config(cfg_a.clone());
        b.set_runner_config(cfg_b.clone());
        assert_eq!(a.runner_config(), cfg_a);
        assert_eq!(b.runner_config(), cfg_b);
        // Re-setting B leaves A's configuration untouched.
        b.set_runner_config(RunnerConfig::default());
        assert_eq!(a.runner_config(), cfg_a);
    }
}
