package pi_subagents

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The port's own tests: behavior the original's tests reach through machinery that is not ported (the serializers, the
// management actions, the settings), or that they leave to the TypeScript types. Each says what it pins.

func TestFrontmatterEdges(t *testing.T) {
	fm, body := ParseFrontmatter("---\r\nname: a\r\ndescription: b\r\n---\r\nbody\r\n")
	eq(t, []string{fm.Get("name"), fm.Get("description"), body}, []string{"a", "b", "body"}, "CRLF input")
	fm, body = ParseFrontmatter("---\nname: a\n--dash: y\n---\nbody")
	eq(t, []string{fm.Get("name"), body}, []string{"a", "body"}, "a line that starts with -- does not end the block")
	_, body = ParseFrontmatter("no header here")
	eq(t, body, "no header here", "no frontmatter")
	_, body = ParseFrontmatter("---\nname: a\nnever closed")
	eq(t, body, "---\nname: a\nnever closed", "unclosed frontmatter is body")
	fm, _ = ParseFrontmatter("---\ndescription: >\n  one\n  two\n\n  three\nname: w\n---\nx")
	eq(t, fm.Get("description"), "one two\nthree", "a blank line inside a folded block")
	fm, _ = ParseFrontmatter("---\n10: ten\n2: two\nname: n\n---\nx")
	eq(t, fm.Keys(), []string{"2", "10", "name"}, "integer-like keys come first, as in a JavaScript object")
	s := func(v string) *string { return &v }
	eq(t, ParseFrontmatterList(s("- a\n- b")), []string{"a", "b"}, "block list")
	eq(t, ParseFrontmatterList(s("foo-bar, - baz")), []string{"foo-bar", "- baz"}, "a hyphen inside a value stays")
	eq(t, ParseFrontmatterList(s("")), []string{}, "empty list")
	eq(t, ParseFrontmatterList(nil), []string(nil), "absent list")
}
func TestPackageNames(t *testing.T) {
	n, e := parsePackageName("--Code  Analysis--", true, "p")
	eq(t, []string{n, e}, []string{"code-analysis", ""}, "edges and spaces")
	_, e = parsePackageName("a.-b", true, "label")
	eq(t, e, "label is invalid after sanitization.", "a name the identifier pattern refuses")
	n, e = parsePackageName("", true, "p")
	eq(t, []string{n, e}, []string{"", ""}, "empty means no package")
	eq(t, frontmatterName("pkg.scout", "", "pkg"), "scout", "the package prefix comes off")
	eq(t, frontmatterName("scout", "", ""), "scout", "no package")
	eq(t, buildRuntimeName("scout", " pkg "), "pkg.scout", "runtime name")
}

func TestResolveEdges(t *testing.T) {
	agents := []AgentConfig{mk("scout", SourceBuiltin, "b"), mk("scout", SourceProject, "p"), mk("scout", SourceUser, "u")}
	a, msg := ResolveAgentName("scout", agents)
	if a == nil || a.Source != SourceProject || msg != "" {
		t.Errorf("same name in several sources picks the highest: %#v %q", a, msg)
	}
	a, _ = ResolveAgentName("", []AgentConfig{mk("x", SourceProject, "p")})
	eq(t, a, (*AgentConfig)(nil), "an empty name resolves to nothing")
	al := mk("worker", SourceProject, "p")
	al.Aliases = []string{"dev"}
	a, _ = ResolveAgentName(" dev ", []AgentConfig{al})
	if a == nil || a.Name != "worker" {
		t.Errorf("alias: %#v", a)
	}
}

func TestDiscoveryEdges(t *testing.T) {
	withTempHome(t)
	dir := tmp(t)
	writeFile(t, filepath.Join(dir, ".pi", "agents", "ignored.chain.md"), "---\nname: ignored-chain\ndescription: x\n---\n\n## a\n\nx\n")
	writeFile(t, filepath.Join(dir, ".pi", "agents", "sub", ".git", "HEAD"), "ref")
	writeFile(t, filepath.Join(dir, ".pi", "agents", "sub", "inner.md"), agentMD("inner", "Inner", "x"))
	writeFile(t, filepath.Join(dir, ".pi", "agents", "nodesc.md"), "---\nname: nodesc\n---\nBody")
	agents := DiscoverAgents(dir, ScopeProject).Agents
	eq(t, findAgent(agents, "ignored-chain"), (*AgentConfig)(nil), "a .chain.md is not an agent")
	eq(t, findAgent(agents, "inner"), (*AgentConfig)(nil), "a directory with its own .git is pruned")
	eq(t, findAgent(agents, "nodesc"), (*AgentConfig)(nil), "a file without a description is not an agent")
	eq(t, len(DiscoverAgents(dir, ScopeProject).Diagnostics), 0, "and is not an error either")

	home := os.Getenv("HOME")
	writeFile(t, filepath.Join(home, ".agents", "uagent.md"), agentMD("uagent", "User", "x"))
	writeFile(t, filepath.Join(home, ".pi", "agent", "agents", "oagent.md"), agentMD("oagent", "Old dir", "x"))
	u := DiscoverAgents(dir, ScopeUser).Agents
	if findAgent(u, "uagent") == nil || findAgent(u, "oagent") == nil {
		t.Errorf("both user directories are read: %#v", u)
	}
}

func TestGitRootResolution(t *testing.T) {
	withTempHome(t)
	repo := tmp(t)
	writeFile(t, filepath.Join(repo, ".git", "HEAD"), "ref")
	writeFile(t, filepath.Join(repo, ".pi", "settings.json"), `{"subagents":{"projectRootResolution":"git-root"}}`)
	nested := filepath.Join(repo, "pkg", "app")
	writeFile(t, filepath.Join(nested, ".pi", "keep"), "")
	eq(t, FindConfiguredProjectRoot(nested), repo, "git-root policy picks the repository root")
	writeFile(t, filepath.Join(repo, ".pi", "settings.json"), `{"subagents":{"projectRootResolution":"nearest"}}`)
	eq(t, FindConfiguredProjectRoot(nested), nested, "nearest policy picks the nearest")
}

func TestAgentFields(t *testing.T) {
	withTempHome(t)
	dir := tmp(t)
	w := func(name, fm string) {
		writeFile(t, filepath.Join(dir, ".pi", "agents", name+".md"), "---\nname: "+name+"\ndescription: D\n"+fm+"---\n\nBody\n")
	}
	w("w", "aliases: developer, coder, w\ntools: read, mcp:search, grep\nthinking: false\nasync: false\nskill: lint, style\nacceptanceRole: writer\ndefaultReads: a.md, b.md\ndefaultProgress: true\n")
	w("bad", "async: maybe\n")
	d := DiscoverAgents(dir, ScopeProject)
	a := findAgent(d.Agents, "w")
	if a == nil {
		t.Fatal("w missing")
	}
	eq(t, a.Aliases, []string{"developer", "coder"}, "an alias equal to the name is dropped")
	eq(t, a.Tools, []string{"read", "grep"}, "tools")
	eq(t, a.McpDirectTools, []string{"search"}, "mcp tools split off")
	eq(t, a.Thinking, any(false), "thinking: false")
	eq(t, *a.DefaultAsync, false, "async false")
	eq(t, a.Skills, []string{"lint", "style"}, "skill")
	eq(t, []any{a.AcceptanceRole, a.DefaultReads, a.DefaultProgress}, []any{"writer", []string{"a.md", "b.md"}, true}, "acceptance role, reads, progress")
	eq(t, findAgent(d.Agents, "bad"), (*AgentConfig)(nil), "an invalid async value drops the agent")
	hasDiag := false
	for _, x := range d.Diagnostics {
		hasDiag = hasDiag || (x.Name == "bad" && strings.Contains(x.Error, "invalid async frontmatter"))
	}
	eq(t, hasDiag, true, "and says why")
	if c, err := parseRunner("type: external-cli\ncommand: ", "x"); err == nil || c != nil {
		t.Errorf("an external-cli runner needs a command: %v", err)
	}
}

func TestManagementEdges(t *testing.T) {
	home := withTempHome(t)
	dir := tmp(t)
	writeFile(t, filepath.Join(dir, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	writeFile(t, filepath.Join(dir, ".pi", "agents", "dup.md"), agentMD("dup", "Project dup", "p"))
	writeFile(t, filepath.Join(home, ".pi", "agent", "agents", "dup.md"), "---\nname: dup\ndescription: Broken user dup\nrunner:\n  type: nope\n---\nx")
	writeFile(t, filepath.Join(home, ".pi", "agent", "agents", "only-user.md"), "---\nname: only-user\ndescription: Broken\nrunner:\n  type: nope\n---\nx")
	writeFile(t, filepath.Join(dir, ".pi", "agents", "pbroken.md"), "---\nname: pbroken\ndescription: Broken\nrunner:\n  type: nope\n---\nx")
	writeFile(t, filepath.Join(home, ".pi", "agent", "agents", "pbroken.md"), agentMD("pbroken", "User valid", "u"))

	r := getAgent(dir, map[string]any{"agent": "  HELPER "})
	if r.isError || !strings.HasPrefix(r.text, "Agent: helper (project)") {
		t.Errorf("a sanitized name finds the agent: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "dup"})
	if r.isError || !strings.Contains(r.text, "Project dup") {
		t.Errorf("a valid project agent shadows a broken user one: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "pbroken"})
	if !r.isError || !strings.Contains(r.text, "has invalid configuration") {
		t.Errorf("a broken project agent blocks a valid user one: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "pbroken", "agentScope": "user"})
	if r.isError || !strings.Contains(r.text, "User valid") {
		t.Errorf("a project diagnostic is out of scope for user: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "only-user", "agentScope": "project"})
	if !r.isError || !strings.Contains(r.text, "not found") {
		t.Errorf("a user diagnostic is out of scope for project: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "only-user"})
	if !r.isError || !strings.Contains(r.text, "has invalid configuration") {
		t.Errorf("a user diagnostic is in scope for both: %+v", r)
	}
	r = getAgent(dir, map[string]any{"agent": "helper", "agentScope": "nowhere"})
	eq(t, r.text, "agentScope must be 'user', 'project', or 'both' for get.", "bad scope")

	l := listAgents(dir, map[string]any{}).text
	if !(strings.Index(l, "User agents") < strings.Index(l, "Project agents")) {
		t.Errorf("sections come user, project, builtin:\n%s", l)
	}
	if strings.Index(l, "- delegate (") > strings.Index(l, "- evidence-auditor (") || strings.Index(l, "- helper (project)") > strings.Index(l, "- pbroken (project") {
		t.Errorf("agents are sorted by name:\n%s", l)
	}
	if !strings.Contains(l, "Invalid agent definitions:") || !strings.Contains(l, "- only-user (user): ") {
		t.Errorf("diagnostics are listed:\n%s", l)
	}
	if !strings.Contains(listAgents(dir, map[string]any{"agentScope": "project"}).text, "- helper (project): Helps") {
		t.Error("project list")
	}
	w := mk("worker", SourceProject, "p")
	w.Aliases = []string{"dev", "coder"}
	eq(t, listLine(w), "- worker (project, aliases: dev, coder): worker agent", "aliases in a list line")
	eq(t, capabilitiesLine(w), "- worker (project, aliases: dev, coder): Description: worker agent; Tools: default/ambient; Model: inherits current session; Thinking: default", "ambient capabilities line")
	w.Tools, w.McpDirectTools, w.Model, w.Thinking, w.AcceptanceRole = []string{"read"}, []string{"gh"}, "x/y", false, "reviewer"
	eq(t, capabilitiesLine(w), "- worker (project, aliases: dev, coder): Description: worker agent; Tools: read, mcp:gh; Model: x/y; Thinking: off; Acceptance role: reviewer", "declared capabilities line")
	w.Tools, w.McpDirectTools, w.Description = []string{}, nil, strings.Repeat("é", 300)
	if l := capabilitiesLine(w); !strings.Contains(l, "Tools: none;") || !strings.Contains(l, strings.Repeat("é", 237)+"...;") {
		t.Errorf("empty tools and a 240-character description cut: %s", l)
	}
	if !strings.Contains(listAgents(dir, map[string]any{"capabilities": true}).text, "Executable agents (capabilities):") {
		t.Error("capabilities header")
	}
}
func TestChildEnvironment(t *testing.T) {
	old := runChild
	t.Cleanup(func() { runChild = old })
	var env []string
	runChild = func(done <-chan struct{}, req childRequest) (childResult, error) {
		env = req.Env
		return childResult{Stdout: "ok"}, nil
	}
	if _, _, err := runAgent(nil, ".", &AgentConfig{Name: "scout", SystemPromptMode: "replace"}, "t", "", nil); err != nil {
		t.Fatal(err)
	}
	// the whole environment is given (childEnv: this process's, less the host's internals), ending with who the child is
	eq(t, env[len(env)-3:], []string{"PIG_SUBAGENT=1", "PIG_SUBAGENT_DEPTH=1", "PIG_AGENT_ROLE=scout"}, "the child knows it is a subagent, how deep and which")
}
