package pi_subagents

// The parent-session marker every child carries (PIG_PARENT_SESSION): the id of the session that delegated it. It is
// plain provenance — this plugin declares no policy and knows nothing of its consumers — and it is what child-side
// tooling such as the shell extension (kcode-shell) uses to orient toward the session that spawned
// the child: its system socket, its approval relay, its workspace policy. Nested children re-declare at every level:
// the marker names the immediate parent's session, and childEnv drops an inherited value.

// The session-instance state lives in subagentRuntime (runtime.go); the package-level
// setParentSessionID/parentSessionIDFor wrappers address the default test runtime.
