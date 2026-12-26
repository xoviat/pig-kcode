package pig_whoami

import "testing"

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
