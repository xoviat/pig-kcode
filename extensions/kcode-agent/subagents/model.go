package pi_subagents

// The child's model is one of two tiers, not an arbitrary provider/id: a
// `reasoning` child spawns with the reasoning model the pig-whoami config
// names (the reasoning tier's own configuration), a `default` child with pig's
// own default model. The tiers are pig-whoami's tiers — the same config file
// decides which models belong to which tier for the system prompt, and names
// the concrete reasoning model here.

import (
	"fmt"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	pig_whoami "github.com/xoviat/pig-kcode/whoami"
)

// The two model tiers a run may name.
const (
	modelDefault   = "default"
	modelReasoning = "reasoning"
)

// normalizeModelTier validates a model input — the call's `model` parameter or
// an agent's frontmatter `model` — and returns the tier it names. The empty
// string and the legacy "inherit" are the default tier; anything else is
// refused, so a run can no longer name an arbitrary model.
func normalizeModelTier(v any) (string, error) {
	s, isStr := v.(string)
	if v != nil && !isStr {
		return "", fmt.Errorf("model must be %q or %q.", modelReasoning, modelDefault)
	}
	switch t := strings.TrimSpace(s); t {
	case "", "inherit", modelDefault:
		return modelDefault, nil
	case modelReasoning:
		return modelReasoning, nil
	default:
		return "", fmt.Errorf("model must be %q or %q (got %q).", modelReasoning, modelDefault, t)
	}
}

// resolveModelTier picks the tier a run spawns with: the call's `model` wins,
// else the agent's frontmatter, else the default tier.
func resolveModelTier(param any, agentModel string) (string, error) {
	if param != nil {
		return normalizeModelTier(param)
	}
	return normalizeModelTier(agentModel)
}

// concreteModel is the legacy RPC argv model spelling: "" for the default tier
// (the old child CLI selected pig's default) or the reasoning model the
// pig-whoami config names. SDK launches resolve the concrete default model in
// launch.go's resolveTierModel instead.
func concreteModel(ctx sdk.Context, tier string) (string, error) {
	if tier == modelDefault {
		return "", nil
	}
	m, err := pig_whoami.ReasoningModel(ctx)
	if err != nil {
		return "", err
	}
	if m == "" {
		return "", fmt.Errorf("the reasoning model is not configured; set \"reasoningModel\" in the pig-whoami config (<config-root>/agent/extensions/pig-whoami/config.json)")
	}
	return m, nil
}
