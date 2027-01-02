//! Port of `internal/runner`'s shell resolution — parity with pi core's
//! documented order, adapted per host: the configured `shellPath` setting
//! first on every platform; on Unix `bash` on PATH first (this tool's
//! payloads are bash scripts — a non-bash `$SHELL` must not silently become
//! the engine), the fixed `/bin`/`/usr/local/bin` locations, then `$SHELL`
//! last. On Windows the order is `shellPath`, `$SHELL`, the standard Git
//! for Windows locations, then `bash` on PATH — Git for Windows' Git Bash is
//! what this extension is TESTED with, and the standard locations sit ahead
//! of PATH precisely so a PATH hit never shadows it — but nothing is gated on
//! it up front: a shell that cannot start is caught by the startup retry,
//! whose exhausted failure names [`MIN_GIT_BASH_VERSION`]. One candidate IS
//! refused outright, with its own error: the WSL launcher
//! (`%SystemRoot%\System32\bash.exe`), which would run the command inside a
//! distro, past this extension's policy. Cached per process.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use crate::runner::ERR_SHELL_UNAVAILABLE;

/// The oldest Git for Windows this extension is tested and supported with.
/// Deliberately NOT enforced before a spawn: a too-old (or non-Git-Bash)
/// shell fails at launch instead, and the exhausted startup-retry failure
/// names this version — the fix travels with the error rather than blocking
/// a call that might have worked.
pub const MIN_GIT_BASH_VERSION: &str = "2.98.0-rc0.windows.1";

// Executable resolution is genuinely process-global but cached by the input
// configured shellPath, so two sessions with different shellPath values never
// overwrite each other's answer. Only successful resolutions are cached.
static RESOLVED: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

fn g<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Find the bash to run using default resolution (no configured shellPath).
pub fn resolve() -> Result<String, String> {
    resolve_for("")
}

/// Find the bash to run for a specific configured shellPath. Cached per input
/// configured value (only successes), so sessions with different settings are
/// isolated while identical process-wide executable lookups are shared.
pub fn resolve_for(configured: &str) -> Result<String, String> {
    if let Some(p) = g(&RESOLVED)
        .as_ref()
        .and_then(|m| m.get(configured).cloned())
    {
        return Ok(p);
    }
    let mut candidates: Vec<String> = Vec::new();
    let configured = configured.to_string();
    if !configured.is_empty() {
        // Explicit user choice wins outright — on Windows it still may not
        // be the WSL launcher (refused in the candidate loop below).
        candidates.push(configured.clone());
    }
    if cfg!(windows) {
        if let Ok(s) = std::env::var("SHELL") {
            if !s.is_empty() {
                candidates.push(s);
            }
        }
        // Git for Windows standard locations BEFORE PATH, so a PATH hit can
        // never shadow Git Bash.
        let prog_files =
            std::env::var("ProgramFiles").unwrap_or_else(|_| "C:\\Program Files".to_string());
        let local = std::env::var("LocalAppData").unwrap_or_default();
        for base in [prog_files.as_str(), local.as_str()] {
            if base.is_empty() {
                continue;
            }
            for rel in [
                "Git\\bin\\bash.exe",
                "Git\\usr\\bin\\bash.exe",
                "Git\\mingw64\\bin\\bash.exe",
            ] {
                candidates.push(format!("{base}\\{rel}"));
            }
        }
        if let Some(p) = look_path("bash") {
            candidates.push(p);
        }
    } else {
        if let Some(p) = look_path("bash") {
            candidates.push(p);
        }
        for fixed in ["/bin/bash", "/usr/local/bin/bash"] {
            candidates.push(fixed.to_string());
        }
        if let Ok(s) = std::env::var("SHELL") {
            if !s.is_empty() {
                candidates.push(s);
            }
        }
    }
    for c in candidates {
        let p = Path::new(&c);
        if p.is_file() {
            #[cfg(windows)]
            {
                // The WSL launcher is not a shell for this tool: a command
                // through it would run inside a distro, past this
                // extension's policy (a Windows confinement cannot reach
                // into the VM). REFUSED — never silently skipped: a shell
                // the caller named must not be swapped for a different one,
                // and a PATH hit must not be quietly ignored either.
                // `run_in_wsl=true` is the supported way to run in WSL.
                if is_wsl_launcher(&c) {
                    return Err(wsl_launcher_refused(&c));
                }
            }
            // Go: EvalSymlinks-else-Clean shape, but dunce-cleaned (no `\\?\`
            // prefix in user-visible shell paths).
            let abs = crate::policy::canonical(&c);
            g(&RESOLVED)
                .get_or_insert_with(HashMap::new)
                .insert(configured.clone(), abs.clone());
            return Ok(abs);
        }
    }
    Err(ERR_SHELL_UNAVAILABLE.to_string())
}

/// Is `path` a Windows `bash.exe` — the shape the MSYS startup handshake
/// instruments (its payload prefix is bash-builtin-only, and the call site
/// is already the confined/mxc branch)? A file-name check on purpose: it
/// does NOT care which bash it is or how new it is — that is
/// [`MIN_GIT_BASH_VERSION`]'s story, told when a launch actually fails.
pub fn is_bash_exe(path: &str) -> bool {
    if !cfg!(windows) {
        return false;
    }
    Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().eq_ignore_ascii_case("bash.exe"))
        .unwrap_or(false)
}

/// Is `path` the WSL launcher — `%SystemRoot%\System32\bash.exe`?
#[cfg(windows)]
fn is_wsl_launcher(path: &str) -> bool {
    let Ok(root) = std::env::var("SystemRoot") else {
        return false;
    };
    let launcher = Path::new(&root).join("System32").join("bash.exe");
    // Separators unified so a candidate written with `/` still matches the
    // launcher built with `\`; case-insensitive, as every Windows path is.
    fn norm(p: &str) -> String {
        p.replace('/', "\\")
    }
    norm(path).eq_ignore_ascii_case(&norm(&launcher.to_string_lossy()))
}

/// The refusal for the WSL launcher — it names both fixes: a real shell,
/// or the supported way to run inside WSL.
#[cfg(windows)]
fn wsl_launcher_refused(path: &str) -> String {
    format!(
        "REFUSED: `{path}` is the Windows Subsystem for Linux launcher, not a shell this \
         extension can run commands in — the command would execute inside a distro, past this \
         extension's policy. Point shellPath at Git Bash (Git for Windows' Git Bash is the tested \
         and supported shell on Windows), or use run_in_wsl=true for a command inside WSL. The \
         command was NOT executed."
    )
}

/// `exec.LookPath("bash")` (PATH-only; PATHEXT-aware on Windows, executable
/// bit required on Unix).
fn look_path(name: &str) -> Option<String> {
    let path = std::env::var("PATH").ok()?;
    #[cfg(windows)]
    {
        let exts: Vec<String> = std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into())
            .split(';')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();
        for dir in std::env::split_paths(&path) {
            let base = dir.join(name);
            if base.is_file() {
                return Some(base.to_string_lossy().into_owned());
            }
            for ext in &exts {
                let cand = dir.join(format!("{name}{ext}"));
                if cand.is_file() {
                    return Some(cand.to_string_lossy().into_owned());
                }
                // case-insensitive ext on Windows filesystems is free; try lower
                let cand = dir.join(format!("{name}{}", ext.to_lowercase()));
                if cand.is_file() {
                    return Some(cand.to_string_lossy().into_owned());
                }
            }
        }
        None
    }
    #[cfg(not(windows))]
    {
        for dir in std::env::split_paths(&path) {
            let base = dir.join(name);
            if is_executable_file(&base) {
                return Some(base.to_string_lossy().into_owned());
            }
        }
        None
    }
}

/// Unix: a PATH hit must be an executable file (the shell is spawned
/// directly, so a non-executable `bash` would fail at spawn).
#[cfg(not(windows))]
fn is_executable_file(p: &std::path::Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    p.is_file()
        && p.metadata()
            .map(|m| m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
}

/// Tests only.
pub fn reset_shell_cache() {
    *g(&RESOLVED) = None;
}

#[cfg(test)]
pub fn resolution_cache_len() -> usize {
    g(&RESOLVED).as_ref().map_or(0, HashMap::len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_MU: Mutex<()> = Mutex::new(());

    /// Unix parity: an existing configured path wins outright, and a
    /// configured-but-missing path falls through to the next candidate.
    #[cfg(not(windows))]
    #[test]
    fn configured_shell_wins_over_everything() {
        let _t = ENV_MU.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        // parity: every candidate is stat'd — the configured path must exist
        let dir = std::env::temp_dir().join("pi-shell-cfg");
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("bash.exe");
        std::fs::write(&exe, b"MZ").unwrap();
        let got = resolve_for(&exe.to_string_lossy()).unwrap();
        assert!(got.replace('\\', "/").ends_with("bash.exe"), "{got}");
        assert!(
            !got.contains("\\\\?\\"),
            "no verbatim prefix in shell paths: {got}"
        );
        // a configured-but-missing path falls through to the next candidate
        // (Go parity: candidates are stat-gated)
        match resolve_for("C:\\custom\\bash.exe") {
            Ok(p) => assert_ne!(
                p.to_lowercase(),
                "c:\\custom\\bash.exe",
                "missing file wins"
            ),
            Err(e) => assert_eq!(e, ERR_SHELL_UNAVAILABLE),
        }
        reset_shell_cache();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Windows: there is no Git Bash gate anymore — an existing configured
    /// `shellPath` wins outright whatever it names (only the WSL launcher
    /// is refused, separately), and a configured-but-missing path falls
    /// through to the next candidate, exactly as on Unix.
    #[cfg(windows)]
    #[test]
    fn configured_shell_is_accepted_without_a_git_bash_gate() {
        let _t = ENV_MU.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let dir = std::env::temp_dir().join("pi-shell-cfg");
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("bash.exe");
        std::fs::write(&exe, b"MZ").unwrap();
        let got = resolve_for(&exe.to_string_lossy())
            .expect("an existing configured shell wins, Git Bash or not");
        assert!(got.replace('\\', "/").ends_with("bash.exe"), "{got}");
        assert!(
            !got.contains("\\\\?\\"),
            "no verbatim prefix in shell paths: {got}"
        );

        // a configured-but-missing path falls through (candidates stay
        // stat-gated; no version probe runs before the stat)
        match resolve_for("C:\\custom\\missing\\bash.exe") {
            Ok(p) => assert_ne!(
                p.to_lowercase(),
                "c:\\custom\\missing\\bash.exe",
                "missing file wins"
            ),
            Err(e) => assert_eq!(e, ERR_SHELL_UNAVAILABLE),
        }
        reset_shell_cache();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The WSL launcher is refused with its own error — it would run the
    /// command inside a distro, past this extension's policy. Machine-class:
    /// needs `%SystemRoot%\System32\bash.exe` to exist (a host without WSL
    /// has nothing to refuse here).
    #[cfg(windows)]
    #[test]
    fn the_wsl_launcher_is_refused_with_its_own_error() {
        let _t = ENV_MU.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let Ok(root) = std::env::var("SystemRoot") else {
            return;
        };
        let launcher = Path::new(&root).join("System32").join("bash.exe");
        if !launcher.is_file() {
            eprintln!("SKIP: no WSL launcher on this host");
            return;
        }
        let err = resolve_for(&launcher.to_string_lossy())
            .expect_err("the WSL launcher must never become the shell");
        assert!(err.starts_with("REFUSED"), "{err}");
        assert!(err.contains("Subsystem for Linux"), "{err}");
        assert!(err.contains("run_in_wsl"), "the supported way out: {err}");
        assert!(err.contains("Git Bash"), "the supported shell: {err}");
        assert!(err.contains("NOT executed"), "fail-closed: {err}");
        reset_shell_cache();
    }

    /// The handshake eligibility predicate: a `bash.exe` name on Windows
    /// only — nothing about which bash it is or how old (that story is told
    /// by the exhausted-retry failure, [`MIN_GIT_BASH_VERSION`]).
    #[test]
    fn only_a_windows_bash_exe_is_handshake_eligible() {
        if cfg!(windows) {
            assert!(is_bash_exe(r"C:\Program Files\Git\bin\bash.exe"));
            assert!(is_bash_exe(r"C:\msys64\usr\bin\BASH.EXE"));
            assert!(!is_bash_exe(r"C:\Program Files\Git\cmd\git.exe"));
            assert!(!is_bash_exe(r"C:\tools\zsh.exe"));
            assert!(!is_bash_exe("/usr/bin/bash"), "a Unix path is not a .exe");
        } else {
            assert!(!is_bash_exe(r"C:\Program Files\Git\bin\bash.exe"));
            assert!(!is_bash_exe("/usr/bin/bash"));
        }
    }

    #[test]
    fn resolve_finds_something_on_this_host_or_fails_cleanly() {
        let _t = ENV_MU.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        match resolve() {
            Ok(p) => assert!(!p.is_empty()),
            // no bash anywhere: one clean failure that names the candidates
            // (and, on Windows, the supported shell to install)
            Err(e) => assert_eq!(e, ERR_SHELL_UNAVAILABLE, "clean failure: {e}"),
        }
    }

    #[test]
    fn resolution_cache_is_keyed_by_configured_input() {
        let _t = ENV_MU.lock().unwrap_or_else(|e| e.into_inner());
        let base =
            std::env::temp_dir().join(format!("kcode-shell-resolve-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let first = base.join("first.sh");
        let second = base.join("second.sh");
        std::fs::write(&first, b"#!/bin/sh").unwrap();
        std::fs::write(&second, b"#!/bin/sh").unwrap();
        let first_s = first.to_string_lossy().into_owned();
        let second_s = second.to_string_lossy().into_owned();
        let got_first = resolve_for(&first_s).expect("first configured shell");
        let got_second = resolve_for(&second_s).expect("second configured shell");
        assert_ne!(
            got_first, got_second,
            "distinct configured inputs must not share a cache entry"
        );
        assert_eq!(crate::policy::canonical(&first_s), got_first);
        assert_eq!(crate::policy::canonical(&second_s), got_second);
        // Resolving the second input must not overwrite the first input's entry.
        assert_eq!(resolve_for(&first_s).unwrap(), got_first);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(windows)]
    #[test]
    fn look_path_finds_cmd() {
        let got = look_path("cmd");
        assert!(got.is_some(), "cmd.exe must be on PATH on Windows");
        assert!(got.unwrap().to_lowercase().ends_with("cmd.exe"));
    }
}
