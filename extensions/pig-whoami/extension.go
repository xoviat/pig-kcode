package pig_whoami

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// Extension returns the pig-whoami factory: one tool, model_info, reporting
// the running model and its configured tier.
func Extension() *sdk.Extension {
	e := sdk.New("pig-whoami")

	e.Tool("model_info",
		"Return the identity and tier of the model running this session.",
		sdk.Schema{"type": "object", "properties": map[string]any{}},
		func(ctx sdk.Context, _ map[string]any) (any, error) {
			model := ctx.Model()
			cfg, err := loadTierConfig(ctx)
			if err != nil {
				return nil, err
			}
			result := map[string]any{
				"model": model,
				"tier":  cfg.tierFor(model),
			}
			// The host decodes a tool reply into its AgentToolResult, whose
			// text lives under "content"; a bare map marshals with no
			// "content" field and reaches the model as an empty result. So
			// send the JSON as Content text and keep the object itself as
			// StructuredContent for programmatic callers.
			data, err := json.Marshal(result)
			if err != nil {
				return nil, fmt.Errorf("pig-whoami: marshal model_info result: %w", err)
			}
			return sdk.ToolResult{Content: string(data), StructuredContent: result}, nil
		})

	return e
}

// Tier names are hardcoded: a config file may only choose which models
// belong to the reasoning tier; everything else is the default tier.
const (
	tierDefault   = "default"
	tierReasoning = "reasoning"
)

// allowedTiers are the only tier values a config file may name.
var allowedTiers = map[string]bool{tierDefault: true, tierReasoning: true}

// tierRule assigns one tier to the models whose ID matches Model, a
// case-insensitive glob where '*' matches any run of characters.
type tierRule struct {
	Model string `json:"model"`
	Tier  string `json:"tier"`
}

// tierConfig is the JSON content of the config file: rules mapping a model
// glob to one of the hardcoded tier names.
type tierConfig struct {
	Rules []tierRule `json:"rules"`
}

// builtinTierConfig is used when no config file exists yet. It mirrors the
// shipped config.json: reasoning-tier markers first; everything else falls
// back to the hardcoded default tier.
var builtinTierConfig = tierConfig{
	Rules: []tierRule{
		{Model: "*mimo-pro*", Tier: tierReasoning},
		{Model: "*k3.1*", Tier: tierReasoning},
	},
}

// configPath returns the tier config location: the extension's own directory
// under the host config root, the pattern pi-permission-system uses
// (<config-root>/agent/extensions/<name>/config.json).
func configPath(ctx sdk.Context) (string, error) {
	home, err := ctx.ConfigHome()
	if err != nil {
		return "", fmt.Errorf("pig-whoami: config home: %w", err)
	}
	return filepath.Join(home, "agent", "extensions", "pig-whoami", "config.json"), nil
}

// loadTierConfig reads the config file, falling back to the built-in default
// when the file does not exist. A file that exists but does not parse is an
// error, so a typo is visible instead of silently ignored.
func loadTierConfig(ctx sdk.Context) (tierConfig, error) {
	path, err := configPath(ctx)
	if err != nil {
		return tierConfig{}, err
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return builtinTierConfig, nil
	}
	if err != nil {
		return tierConfig{}, fmt.Errorf("pig-whoami: read %s: %w", path, err)
	}
	var cfg tierConfig
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields() // "defaultTier" and friends are rejected, not ignored
	if err := dec.Decode(&cfg); err != nil {
		return tierConfig{}, fmt.Errorf("pig-whoami: parse %s: %w", path, err)
	}
	for _, r := range cfg.Rules {
		if !allowedTiers[r.Tier] {
			return tierConfig{}, fmt.Errorf("pig-whoami: %s: rule for %q has tier %q, must be %q or %q", path, r.Model, r.Tier, tierDefault, tierReasoning)
		}
	}
	return cfg, nil
}

// tierFor returns the first matching rule's tier, else the hardcoded
// default tier.
func (c tierConfig) tierFor(model string) string {
	for _, r := range c.Rules {
		if globMatch(r.Model, model) {
			return r.Tier
		}
	}
	return tierDefault
}

// globMatch matches name against pattern case-insensitively, where '*'
// matches any run of characters, including none and including '/'.
func globMatch(pattern, name string) bool {
	pattern, name = strings.ToLower(pattern), strings.ToLower(name)
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == name
	}
	// First part must be a prefix, last part a suffix, middle parts appear
	// in order.
	if !strings.HasPrefix(name, parts[0]) {
		return false
	}
	name = name[len(parts[0]):]
	last := parts[len(parts)-1]
	if len(parts) > 1 && !strings.HasSuffix(name, last) {
		return false
	}
	name = name[:len(name)-len(last)]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(name, part)
		if i < 0 {
			return false
		}
		name = name[i+len(part):]
	}
	return true
}
