package pi_subagents

// The backend-neutral launch specification. A run resolves its agent definition, model
// tier, effective tools, system prompt, extensions and pinned session once, into a
// launchSpec. The SDK backend translates it into ctx.CreateAgentSession options; the
// legacy RPC compatibility path renders the same fields as argv for an old sidecar run.
// Sidecar v2 persists the spec, never an argv.

import (
	"fmt"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"

	pig_whoami "github.com/xoviat/pig-kcode/whoami"
)

// launchModel names a concrete model by provider and ID. A nil model means the host's
// configured default is unresolved and the host selects it.
type launchModel struct {
	Provider string `json:"provider"`
	ID       string `json:"id"`
}

// Spec is the model's "provider/id" wire spelling (a bare id is OpenAI's, as Pi's).
func (m launchModel) Spec() string {
	if m.Provider == "" {
		return m.ID
	}
	if m.ID == "" {
		return m.Provider
	}
	return m.Provider + "/" + m.ID
}

// launchSpec is what a child launch asks for, independent of the child backend.
type launchSpec struct {
	Backend string `json:"backend,omitempty"`
	Agent   string `json:"agent,omitempty"`
	Cwd     string `json:"cwd,omitempty"`
	// Model is the concrete model the tier resolved to (default: the host configured
	// default; reasoning: pig-whoami's reasoningModel). Nil leaves host selection.
	Model         *launchModel `json:"model,omitempty"`
	ThinkingLevel string       `json:"thinkingLevel,omitempty"`
	// Tools preserves nil (no restriction, the host's default set) versus a non-nil
	// empty list (an allowlist of nothing).
	Tools *[]string `json:"tools,omitempty"`
	// SystemPrompt and SystemPromptMode follow the agent definition's append/replace
	// shape; the completion contract is appended when the options are built.
	SystemPrompt     string `json:"systemPrompt,omitempty"`
	SystemPromptMode string `json:"systemPromptMode,omitempty"`
	// Extensions preserves nil (ambient discovery) versus a non-nil list, and
	// SubagentOnlyExtensions are always added on top.
	Extensions             *[]string `json:"extensions,omitempty"`
	SubagentOnlyExtensions []string  `json:"subagentOnlyExtensions,omitempty"`
	SessionDir             string    `json:"sessionDir,omitempty"`
	SessionID              string    `json:"sessionId,omitempty"`
	SessionFile            string    `json:"sessionFile,omitempty"`
	Fork                   bool      `json:"fork,omitempty"`
	BackgroundTasks        bool      `json:"backgroundTasks,omitempty"`
}

func cloneStrings(v []string) []string {
	if v == nil {
		return nil
	}
	out := make([]string, len(v))
	copy(out, v)
	return out
}

func cloneSpec(in *launchSpec) *launchSpec {
	if in == nil {
		return nil
	}
	out := *in
	if in.Model != nil {
		m := *in.Model
		out.Model = &m
	}
	if in.Tools != nil {
		t := cloneStrings(*in.Tools)
		out.Tools = &t
	}
	if in.Extensions != nil {
		e := cloneStrings(*in.Extensions)
		out.Extensions = &e
	}
	out.SubagentOnlyExtensions = cloneStrings(in.SubagentOnlyExtensions)
	return &out
}

// buildLaunchSpec resolves an AgentConfig and the effective parent tool set into the
// backend-neutral spec. dir/id/sessionFile/fork pin the child session.
func buildLaunchSpec(a *AgentConfig, model *launchModel, parentTools []string, cwd, dir, id, sessionFile string, fork bool) *launchSpec {
	spec := &launchSpec{
		Backend:          "sdk",
		Agent:            a.Name,
		Cwd:              cwd,
		ThinkingLevel:    childThinkingLevel(a),
		SystemPrompt:     strings.TrimSpace(a.SystemPrompt),
		SystemPromptMode: a.SystemPromptMode,
		SessionDir:       dir,
		SessionID:        id,
		SessionFile:      sessionFile,
		Fork:             fork,
		BackgroundTasks:  hasBackgroundTaskCapability(a, parentTools),
	}
	if model != nil {
		m := *model
		spec.Model = &m
	}
	if tools := effectiveTools(a, parentTools); tools != nil {
		cp := cloneStrings(tools)
		if cp == nil {
			cp = []string{}
		}
		spec.Tools = &cp
	}
	if a.Extensions != nil {
		cp := cloneStrings(a.Extensions)
		if cp == nil {
			cp = []string{}
		}
		spec.Extensions = &cp
	}
	spec.SubagentOnlyExtensions = cloneStrings(a.SubagentOnlyExtensions)
	return spec
}

// childThinkingLevel maps the definition's thinking to the session option: a level
// string as written, false to "off", unset/true to the host default ("").
func childThinkingLevel(a *AgentConfig) string {
	switch t := a.Thinking.(type) {
	case string:
		return t
	case bool:
		if !t {
			return "off"
		}
	}
	return ""
}

// resourceOptions translates the spec's prompt and extension fields into the SDK's
// structured resource selection. Nil vs non-nil is preserved for tools and extensions.
func (s *launchSpec) resourceOptions() sdk.ResourceOptions {
	var res sdk.ResourceOptions
	prompt := strings.TrimSpace(s.SystemPrompt)
	switch {
	case prompt == "":
		res.AppendSystemPrompt = []string{childCompletionContract}
	case s.SystemPromptMode == "append":
		res.AppendSystemPrompt = []string{prompt + "\n\n" + childCompletionContract}
	default: // replace: the definition's whole prompt, the contract at its end
		replaced := prompt + "\n\n" + childCompletionContract
		res.SystemPrompt = &replaced
	}
	var exts []string
	if s.Extensions != nil {
		res.NoExtensions = true
		exts = append(exts, *s.Extensions...)
		exts = append(exts, s.SubagentOnlyExtensions...)
	} else {
		exts = append(exts, s.SubagentOnlyExtensions...)
	}
	seen := map[string]bool{}
	var unique []string
	for _, e := range exts {
		if e == "" || seen[e] {
			continue
		}
		seen[e] = true
		unique = append(unique, e)
	}
	if len(unique) > 0 {
		res.AdditionalExtensionPaths = unique
	}
	return res
}

// toolsOption returns the SDK Tools value with nil and empty distinct.
func (s *launchSpec) toolsOption() []string {
	if s.Tools == nil {
		return nil
	}
	cp := cloneStrings(*s.Tools)
	if cp == nil {
		cp = []string{}
	}
	return cp
}

// legacyArgs renders the spec's launch flags for the old RPC compatibility adapter and
// for the test runner seam, preserving buildChildArgs' exact flag contract.
func (s *launchSpec) legacyArgs() []string {
	args := []string{}
	if s.Model != nil && s.Model.Spec() != "" {
		args = append(args, "--model", s.Model.Spec())
	}
	if s.ThinkingLevel != "" {
		args = append(args, "--thinking", s.ThinkingLevel)
	}
	if s.Tools != nil {
		args = append(args, "--tools", strings.Join(*s.Tools, ","))
	}
	prompt := strings.TrimSpace(s.SystemPrompt)
	switch {
	case prompt == "":
		args = append(args, "--append-system-prompt", childCompletionContract)
	case s.SystemPromptMode == "append":
		args = append(args, "--append-system-prompt", prompt+"\n\n"+childCompletionContract)
	default:
		args = append(args, "--system-prompt", prompt+"\n\n"+childCompletionContract)
	}
	var exts []string
	if s.Extensions != nil {
		args = append(args, "--no-extensions")
		exts = append(exts, *s.Extensions...)
		exts = append(exts, s.SubagentOnlyExtensions...)
	} else {
		exts = append(exts, s.SubagentOnlyExtensions...)
	}
	seen := map[string]bool{}
	for _, e := range exts {
		if e == "" || seen[e] {
			continue
		}
		seen[e] = true
		args = append(args, "--extension", e)
	}
	if s.SessionDir != "" && s.SessionID != "" {
		args = append(args, "--session-dir", s.SessionDir, "--session-id", s.SessionID)
	}
	return args
}

// resolveTierModel resolves the concrete model for a tier: default is the host's
// configured default provider/model (never the parent session's saved model, even for
// context: "fork"); reasoning is pig-whoami's configured reasoningModel.
func resolveTierModel(ctx sdk.Context, tier string) (*launchModel, map[string]any, error) {
	return resolveTierModelIn(ctx, tier, "")
}

func resolveTierModelIn(ctx sdk.Context, tier, cwd string) (*launchModel, map[string]any, error) {
	if tier == modelDefault {
		ref, err := resolveDefaultModel(ctx, cwd)
		if err != nil {
			return nil, nil, err
		}
		if ref == nil {
			return nil, nil, nil
		}
		return ref, modelObject(ctx, *ref), nil
	}
	spec, err := pig_whoami.ReasoningModel(ctx)
	if err != nil {
		return nil, nil, err
	}
	if spec == "" {
		return nil, nil, fmt.Errorf("the reasoning model is not configured; set \"reasoningModel\" in the pig-whoami config (<config-root>/agent/extensions/pig-whoami/config.json)")
	}
	ref, ok := parseModelRef(spec)
	if !ok {
		return nil, nil, fmt.Errorf("invalid reasoningModel %q; expected provider/model", spec)
	}
	return &ref, modelObject(ctx, ref), nil
}

// parseModelRef splits Pi's "provider/id" spelling at the first slash; a bare id is
// OpenAI's, matching Pi's CLI and BuildModel.
func parseModelRef(spec string) (launchModel, bool) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return launchModel{}, false
	}
	provider, id, found := strings.Cut(spec, "/")
	if !found {
		return launchModel{Provider: "openai", ID: spec}, true
	}
	provider, id = strings.TrimSpace(provider), strings.TrimSpace(id)
	if provider == "" || id == "" {
		return launchModel{}, false
	}
	return launchModel{Provider: provider, ID: id}, true
}

// resolveDefaultModel reads the host configured default provider/model from the
// effective settings. It never reads the parent session's active or saved model.
func resolveDefaultModel(ctx sdk.Context, cwd string) (*launchModel, error) {
	if provider, modelID := defaultFromSettings(ctx); provider != "" && modelID != "" {
		return &launchModel{Provider: provider, ID: modelID}, nil
	}
	// Fallbacks for hosts/test seams that expose the default through the settings
	// manager graph object rather than the replicated settings state.
	if settings, err := sdk.SettingsManagerCreate(ctx, cwd, nil, nil); err == nil {
		provider, _ := settings.GetDefaultProvider()
		modelID, _ := settings.GetDefaultModel()
		if provider != nil && modelID != nil && strings.TrimSpace(*provider) != "" && strings.TrimSpace(*modelID) != "" {
			return &launchModel{Provider: strings.TrimSpace(*provider), ID: strings.TrimSpace(*modelID)}, nil
		}
	}
	// A host with no explicit default still has an available model; selecting it
	// explicitly keeps a forked session from restoring the parent's saved model.
	if models, err := ctx.ModelRegistry().GetAvailable(); err == nil && len(models) > 0 {
		if ref, ok := modelRefFromObject(models[0]); ok {
			return &ref, nil
		}
	}
	return nil, nil
}

func defaultFromSettings(ctx sdk.Context) (provider, model string) {
	settings, err := ctx.GetSettings()
	if err != nil {
		return "", ""
	}
	provider, _ = settings["defaultProvider"].(string)
	model, _ = settings["defaultModel"].(string)
	return strings.TrimSpace(provider), strings.TrimSpace(model)
}

// modelObject resolves a model ref to the host registry's model object. The host only
// needs provider and id to resolve the model; a minimal object is used when the registry
// cannot return the full object.
func modelObject(ctx sdk.Context, ref launchModel) map[string]any {
	if object, err := ctx.ModelRegistry().Find(ref.Provider, ref.ID); err == nil {
		if _, ok := modelRefFromObject(object); ok {
			return object
		}
	}
	return map[string]any{"provider": ref.Provider, "id": ref.ID}
}

func modelRefFromObject(object map[string]any) (launchModel, bool) {
	if object == nil {
		return launchModel{}, false
	}
	provider, _ := object["provider"].(string)
	id, _ := object["id"].(string)
	if provider == "" || id == "" {
		return launchModel{}, false
	}
	return launchModel{Provider: provider, ID: id}, true
}

// refreshModelObject resolves the persisted launch model against the host registry for a
// resume; the persisted provider/id stays authoritative if the registry cannot expand it.
func refreshModelObject(ctx sdk.Context, ref *launchModel) map[string]any {
	if ref == nil {
		return nil
	}
	return modelObject(ctx, *ref)
}
