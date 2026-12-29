package pi_subagents

import (
	"path/filepath"
	"testing"
)

// The `subagents.defaultThinking` and `agentOverrides.<name>.thinking` settings. The model has no setting any more:
// a child runs one of the two model tiers (model.go), configured in pig-whoami's config, so no settings file can name
// a model.

func TestThinkingSettings(t *testing.T) {
	home := withTempHome(t)
	cwd := tmp(t)
	userSettings := filepath.Join(home, ".pi", "agent", "settings.json")
	projectSettings := filepath.Join(cwd, ".pi", "settings.json")

	writeFile(t, userSettings, `{"subagents": {"defaultThinking": "low", "agentOverrides": {
		"scout": {"thinking": "off"}, "worker": {"thinking": false}, "oracle": {"tools": "read"}}}}`)
	d, err := subagentSettingsFor(cwd, ScopeBoth)
	eq(t, err, nil, "error")
	eq(t, d, subagentSettings{defaultThinking: "low",
		thinking: map[string]any{"scout": "off", "worker": false}},
		"the user's, trimmed; other override fields are not read")

	scout := d.apply(AgentConfig{Name: "scout", Thinking: "high"})
	eq(t, scout.Thinking, any("off"), "an override wins over the definition")
	worker := d.apply(AgentConfig{Name: "worker", Thinking: "high"})
	eq(t, worker.Thinking, any("low"), "false clears the definition's value, and the default fills it")
	own := d.apply(AgentConfig{Name: "other", Thinking: false})
	eq(t, own.Thinking, any(false), "the definition's thinking, off, wins over the defaults")
	bare := d.apply(AgentConfig{Name: "other"})
	eq(t, bare.Thinking, any("low"), "the defaults fill what the definition leaves unset")
	eq(t, buildChildArgs(&scout, "", nil), []string{"--thinking", "off"}, "the child gets it")

	eq(t, subagentSettings{}.apply(AgentConfig{Name: "a"}).Thinking, nil, "without a default, thinking stays unset")

	writeFile(t, projectSettings, `{"subagents": {"defaultThinking": "high", "agentOverrides": {"scout": {"thinking": "minimal"}}}}`)
	d, _ = subagentSettingsFor(cwd, ScopeBoth)
	eq(t, []any{d.defaultThinking, d.thinking["scout"], d.thinking["worker"]},
		[]any{"high", "minimal", false}, "the project's where it sets one, field by field")
	d, _ = subagentSettingsFor(cwd, ScopeUser)
	eq(t, []any{d.defaultThinking, d.thinking["scout"]}, []any{"low", "off"}, "scope user reads no project settings")
	d, _ = subagentSettingsFor(cwd, ScopeProject)
	eq(t, []any{d.defaultThinking, d.thinking["scout"], d.thinking["worker"]},
		[]any{"high", "minimal", nil}, "scope project reads no user settings")

	// A settings file that names a model is ignored, not read: the model is one of the two tiers now.
	writeFile(t, projectSettings, `{"subagents": {"defaultModel": "p/project"}}`)
	d, err = subagentSettingsFor(cwd, ScopeBoth)
	eq(t, err, nil, "a defaultModel setting is an unknown key, ignored")

	for body, msg := range map[string]string{
		`{"subagents": {"defaultThinking": 1}}`:                            "Subagent settings in '" + projectSettings + "' have invalid 'defaultThinking'; expected a non-empty string.",
		`{"subagents": {"agentOverrides": {"scout": "p/x"}}}`:              "Builtin override 'scout' in '" + projectSettings + "' must be an object.",
		`{"subagents": {"agentOverrides": {"scout": {"thinking": null}}}}`: "has invalid 'thinking'; expected a string or false.",
	} {
		writeFile(t, projectSettings, body)
		_, err = subagentSettingsFor(cwd, ScopeBoth)
		hasMatch(t, err, msg)
	}
	writeFile(t, projectSettings, `{"subagents": {"agentOverrides": ["scout"]}}`)
	_, err = subagentSettingsFor(cwd, ScopeBoth)
	eq(t, err, nil, "an agentOverrides that is not an object is ignored, as in the original")
}
