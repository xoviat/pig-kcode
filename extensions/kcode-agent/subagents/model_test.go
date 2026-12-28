package pi_subagents

// The two model tiers (model.go): a run names `reasoning` or `default` and
// nothing else, the default tier spawns with pig's own default model, and the
// reasoning tier with the reasoning model the pig-whoami config names.

import (
	"path/filepath"
	"strings"
	"testing"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

func TestModelTiersAreTheOnlyModels(t *testing.T) {
	for in, want := range map[any]string{
		nil: "default", "": "default", "inherit": "default", "default": "default",
		"  default  ": "default", "reasoning": "reasoning", " reasoning ": "reasoning",
	} {
		got, err := normalizeModelTier(in)
		if err != nil {
			t.Errorf("normalizeModelTier(%#v): %v", in, err)
			continue
		}
		eq(t, got, want, "tier for "+strings.TrimSpace(toString(in)))
	}
	for _, bad := range []any{"p/mimo", "provider/model", "REASONING", "inherit-model", 5} {
		_, err := normalizeModelTier(bad)
		if err == nil || !strings.Contains(err.Error(), `model must be "reasoning" or "default"`) {
			t.Errorf("normalizeModelTier(%#v): %v, want the tier refusal", bad, err)
		}
	}
}

// toString renders a nil as "" for the assertion messages above.
func toString(v any) string {
	s, _ := v.(string)
	return s
}

func TestResolveModelTierPrefersTheCall(t *testing.T) {
	got, err := resolveModelTier("reasoning", "default")
	eq(t, []any{got, err == nil}, []any{"reasoning", true}, "the call's tier wins")
	got, err = resolveModelTier(nil, "reasoning")
	eq(t, []any{got, err == nil}, []any{"reasoning", true}, "the agent's tier when the call names none")
	got, err = resolveModelTier(nil, "")
	eq(t, []any{got, err == nil}, []any{"default", true}, "no agent model is the default tier")
	got, err = resolveModelTier(nil, "inherit")
	eq(t, []any{got, err == nil}, []any{"default", true}, "the legacy inherit is the default tier")
}

func TestDefaultTierSpawnsPigsOwnDefaultModel(t *testing.T) {
	m, err := concreteModel(sdk.Context{}, modelDefault)
	eq(t, err, nil, "the default tier needs no configuration")
	eq(t, m, "", "no --model flag: the child runs with pig's default model")
}

func TestReasoningTierSpawnsTheWhoamiConfiguredModel(t *testing.T) {
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	_, err := concreteModel(sdk.Context{}, modelReasoning)
	if err == nil || !strings.Contains(err.Error(), "the reasoning model is not configured") {
		t.Fatalf("no config yet: %v", err)
	}
	writeFile(t, filepath.Join(home, "agent", "extensions", "pig-whoami", "config.json"),
		`{"rules": [{"model": "*mimo*pro*", "tier": "reasoning"}], "reasoningModel": "  p/mimo-pro  "}`)
	m, err := concreteModel(sdk.Context{}, modelReasoning)
	eq(t, err, nil, "the configured reasoning model")
	eq(t, m, "p/mimo-pro", "trimmed, from the pig-whoami config the tiers share")
}
