//! kcode-shell-core — the engine behind the `kcode-shell` extension.
//!
//! Everything here is deliberately **pig-sdk-free**: no `pig_sdk`, no host
//! socket, no `PIG_EXT_*` plumbing. That boundary exists so the same code can
//! be compiled and executed somewhere the pig SDK is not available — today
//! inside WSL, where the `wsl` bash jobs build this crate from source at job
//! time and run [`bin@kcode_wsl_runner`] to apply the very same `ContainerRequest`
//! through mxc's Bubblewrap backend.
//!
//! The extension crate (`kcode-shell`) is the pig-facing surface: the
//! composed `bash` tool, task tools, commands, notifications, session
//! wiring. It re-exports these modules at its crate root
//! (`kcode_shell::policy`, `kcode_shell::runner`, …), so every
//! `crate::policy::…` path in the extension layer keeps pointing at the one
//! definition.
//!
//! Modules:
//! - [`policy`] — modes, file-effect roots, and `sandbox.json` defaults;
//!   the mode override is owned by the agent extension;
//! - [`runner`] — shell resolution, `ContainerRequest` build, the one spawn
//!   path (mxc confined / bare), the convergence epoch, gh-credential
//!   pass-through;
//! - [`bg`] — job registry, lifecycle and tree-kill handles, output,
//!   notifications, UI surface;
//! - [`escalate`] — the escalation ladder and its model-visible markers;
//! - [`classify`] — exit/output classification (denials, runner failures);
//! - [`wsl`] — the `run_in_wsl=true` bash jobs: Windows-side job construction
//!   (path translation, payload, bootstrap) and the in-WSL runner bin.

pub mod bg;
pub mod classify;
pub mod escalate;
pub mod policy;
pub mod runner;
pub mod wsl;
