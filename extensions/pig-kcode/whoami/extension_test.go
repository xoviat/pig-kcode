package pig_whoami

import (
	"os"
	"path/filepath"
	"testing"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

func TestRewriteModelPolicy(t *testing.T) {
	const input = `# Model policy: reasoning

Delegate subtasks when desired.

Trust delegate summaries.

# Model policy: default

Do the work directly.

Trust delegate summaries.
`
	const wantDefault = `# Model policy

Do the work directly.

Trust delegate summaries.

# Model identity

mimo-v2.6-flash
`
	const wantReasoning = `# Model policy

Delegate subtasks when desired.

Trust delegate summaries.

# Model identity

mimo-v2.6-flash
`

	if got := rewriteModelPolicy(input, "default", "xiaomi/mimo-v2.6-flash"); got != wantDefault {
		t.Errorf("default tier rewrite:\ngot:\n%s\nwant:\n%s", got, wantDefault)
	}
	if got := rewriteModelPolicy(input, "reasoning", "xiaomi/mimo-v2.6-flash"); got != wantReasoning {
		t.Errorf("reasoning tier rewrite:\ngot:\n%s\nwant:\n%s", got, wantReasoning)
	}
}

// Text outside the policy sections survives, and an unmatched tier still
// yields the identity section.
func TestRewriteModelPolicyKeepsOtherText(t *testing.T) {
	const input = `Preamble.

# Model policy: reasoning

Reasoning rules.

# Notes

Trailing note.
`
	const want = `Preamble.

# Notes

Trailing note.

# Model identity

mimo-v2.6-flash
`
	if got := rewriteModelPolicy(input, "default", "xiaomi/mimo-v2.6-flash"); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestModelShortName(t *testing.T) {
	for in, want := range map[string]string{
		"xiaomi/mimo-v2.6-flash": "mimo-v2.6-flash",
		"mimo-v2.6-flash":        "mimo-v2.6-flash",
		"":                       "",
	} {
		if got := modelShortName(in); got != want {
			t.Errorf("modelShortName(%q) = %q, want %q", in, got, want)
		}
	}
}

// The config file also names the reasoning model the subagents part spawns
// for a `model: reasoning` run (subagents/model.go): present, trimmed; absent
// from the built-in config; and a file that does not parse stays an error.
func TestReasoningModelConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	path := filepath.Join(home, "agent", "extensions", "pig-whoami", "config.json")

	got, err := ReasoningModel(sdk.Context{})
	if err != nil || got != "" {
		t.Fatalf("without a config: %q, %v; want \"\", nil", got, err)
	}

	write := func(body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"rules": [{"model": "*mimo*pro*", "tier": "reasoning"}], "reasoningModel": "  p/mimo-pro  "}`)
	got, err = ReasoningModel(sdk.Context{})
	if err != nil || got != "p/mimo-pro" {
		t.Fatalf("the configured reasoning model: %q, %v; want \"p/mimo-pro\", nil", got, err)
	}

	write(`{"rules": [], "nope": 1}`)
	if _, err := ReasoningModel(sdk.Context{}); err == nil {
		t.Error("an unknown field is still refused, not ignored")
	}
	write(`{"reasoningModel": 5}`)
	if _, err := ReasoningModel(sdk.Context{}); err == nil {
		t.Error("a reasoningModel of the wrong type is an error")
	}
}
