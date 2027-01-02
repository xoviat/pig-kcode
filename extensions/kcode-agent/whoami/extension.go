package pig_whoami

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// New returns the pig-whoami factory: one before_agent_start handler
// that writes the running model's policy and identity into the appended
// system prompt.
// Register wires pig-whoami's handler onto e (pig-kcode registers all four
// factories on one *sdk.Extension).
func Register(e *sdk.Extension) {
	e.OnEvent(sdk.EventBeforeAgentStart, updateAppendSystem)
}

// updateAppendSystem rewrites data["systemPromptOptions"]["appendSystemPrompt"]
// in place: the host hands that map back to the prompt builder, so the edit
// reaches the system prompt without a return payload.
func updateAppendSystem(ctx sdk.Context, data map[string]any) (any, error) {
	options, ok := data["systemPromptOptions"].(map[string]any)
	if !ok {
		return nil, nil
	}
	current, _ := options["appendSystemPrompt"].(string)
	if current == "" {
		return nil, nil
	}
	cfg, err := loadTierConfig(ctx)
	if err != nil {
		return nil, err
	}
	// Recompute from this session's actual active model, never the parent's: a forked
	// or delegated child runs whoami in its own extension instance with its own state.
	model := currentModel(ctx)
	options["appendSystemPrompt"] = rewriteModelPolicy(current, cfg.tierFor(model), model)
	return nil, nil
}

// currentModel is the resolved model identity whoami describes: the provider-qualified
// model when the host knows the provider, else the bare model id.
func currentModel(ctx sdk.Context) string {
	if qualified := ctx.ModelQualified(); qualified != "" {
		return qualified
	}
	return ctx.Model()
}

// policyHeader is the level-one header of the per-tier sections this
// extension rewrites ("# Model policy: reasoning", "# Model policy: default").
const policyHeader = "# Model policy"

// identityHeader is the level-one header of the section this extension appends.
const identityHeader = "# Model identity"

// rewriteModelPolicy keeps only the section titled "# Model policy: <tier>",
// retitles it "# Model policy", drops the other tier's section, keeps any text
// outside those sections, and appends the model identity section.
func rewriteModelPolicy(appendSystem, tier, model string) string {
	keep := policyHeader + ": " + tier
	lines := strings.Split(appendSystem, "\n")
	out := make([]string, 0, len(lines)+4)
	for i := 0; i < len(lines); i++ {
		header := strings.TrimSpace(lines[i])
		if header == identityHeader {
			// A stale identity section (for example one inherited from the parent's
			// already-rewritten prompt) is dropped; the actual model's is appended below.
			end := i + 1
			for end < len(lines) && !strings.HasPrefix(lines[end], "# ") {
				end++
			}
			i = end - 1
			continue
		}
		if header != policyHeader && !strings.HasPrefix(header, policyHeader+": ") {
			out = append(out, lines[i])
			continue
		}
		// A policy section runs to the next level-one header, or the end.
		end := i + 1
		for end < len(lines) && !strings.HasPrefix(lines[end], "# ") {
			end++
		}
		if header == keep {
			out = append(out, policyHeader)
			out = append(out, lines[i+1:end]...)
		}
		i = end - 1
	}
	text := strings.TrimRight(strings.Join(out, "\n"), " \t\n")
	identity := identityHeader + "\n\n" + modelShortName(model)
	if text == "" {
		return identity + "\n"
	}
	return text + "\n\n" + identity + "\n"
}

// modelShortName strips the provider prefix: "xiaomi/mimo-v2.6-flash" is
// reported as "mimo-v2.6-flash".
func modelShortName(model string) string {
	if _, name, ok := strings.Cut(model, "/"); ok && name != "" {
		return name
	}
	return model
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
// glob to one of the hardcoded tier names, and the concrete model the
// reasoning tier names (`reasoningModel`, "" when unset) — the model a
// `model: reasoning` subagent spawns, while a default-model child runs with
// pig's own default and needs no configuration.
type tierConfig struct {
	Rules          []tierRule `json:"rules"`
	ReasoningModel string     `json:"reasoningModel"`
}

// builtinTierConfig is used when no config file exists yet. It mirrors the
// shipped config.json: reasoning-tier markers first; everything else falls
// back to the hardcoded default tier.
var builtinTierConfig = tierConfig{
	Rules: []tierRule{
		{Model: "*mimo*pro*", Tier: tierReasoning},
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

// ReasoningModel returns the concrete model the reasoning tier names in the
// config file (trimmed; "" when it names none). pig-kcode's subagents part
// reads it for a `model: reasoning` run; a `model: default` run needs
// nothing: it spawns with pig's own default model.
func ReasoningModel(ctx sdk.Context) (string, error) {
	cfg, err := loadTierConfig(ctx)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(cfg.ReasoningModel), nil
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
