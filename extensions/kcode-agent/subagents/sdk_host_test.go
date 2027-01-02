package pi_subagents_test

// Focused fake-host tests for the SDK child session backend: creation options,
// provenance, lifecycle/reuse/steering/resume, output, default vs fork model selection,
// and legacy sidecar compatibility.

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pigkcode "github.com/xoviat/pig-kcode"
	sub "github.com/xoviat/pig-kcode/subagents"
)

// fakeChildHost simulates the PiG host's session graph and child-session wire for the
// tests: it records every option the extension sends and scripts child prompts.
type fakeChildHost struct {
	t *testing.T
	h *Host

	mu              sync.Mutex
	managers        map[string]*fakeManager
	nextHandle      int
	creates         []map[string]any
	binds           []map[string]any
	prompts         []map[string]any
	queues          []map[string]any
	aborts          []map[string]any
	disposes        []map[string]any
	emits           []map[string]any
	models          map[string]map[string]any
	parentSession   string
	parentDir       string
	parentFile      string
	parentEntries   []map[string]any
	promptAnswer    func(text string) (answer string, stopReason string, errorMsg string)
	blockPrompt     chan struct{}
	blockOnce       bool
	childSeq        int
	lastChild       string
	openFiles       []string
	forkBranch      string
	activeTools     []string
	blockEmit       chan struct{}
	blockCreate     chan struct{}
	blockCreateOnce bool
}

type fakeManager struct {
	kind    string
	op      string
	id      string
	file    string
	dir     string
	entries []map[string]any
}

func newFakeChildHost(t *testing.T, h *Host) *fakeChildHost {
	f := &fakeChildHost{t: t, h: h, managers: map[string]*fakeManager{}, models: map[string]map[string]any{}}
	f.promptAnswer = func(text string) (string, string, string) { return "answer: " + text, "stop", "" }
	return f
}

func (f *fakeChildHost) handler() func(method string, args map[string]any) (any, string) {
	return func(method string, args map[string]any) (any, string) {
		if method == "childSession.emit" {
			f.mu.Lock()
			f.emits = append(f.emits, cloneMap(args))
			block := f.blockEmit
			f.mu.Unlock()
			if block != nil {
				<-block
			}
			return map[string]any{"emitted": false}, ""
		}
		if method == "childSession.create" {
			f.mu.Lock()
			block := f.blockCreate
			once := f.blockCreateOnce
			if block != nil && once {
				f.blockCreateOnce = false
				f.mu.Unlock()
				<-block
			} else {
				f.mu.Unlock()
			}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		switch method {
		case "getSessionFile":
			if f.parentFile == "" {
				return map[string]any{"sessionFile": nil}, ""
			}
			return map[string]any{"sessionFile": f.parentFile}, ""
		case "sessionRead":
			m, _ := args["method"].(string)
			switch m {
			case "getSessionDir":
				return f.parentDir, ""
			case "getSessionId":
				return f.parentSession, ""
			case "getEntries":
				if f.parentEntries == nil {
					return []any{}, ""
				}
				return f.parentEntries, ""
			case "getHeader":
				return map[string]any{"id": f.parentSession, "cwd": f.parentDir}, ""
			}
			return "", ""
		case "getActiveTools":
			tools := f.activeTools
			if tools == nil {
				tools = []string{}
			}
			return map[string]any{"tools": tools}, ""
		case "getModel":
			provider, _ := args["provider"].(string)
			id, _ := args["modelId"].(string)
			if id == "" {
				id, _ = args["id"].(string)
			}
			if model := f.models[provider+"/"+id]; model != nil {
				return model, ""
			}
			return nil, ""
		case "sessionGraph.new":
			return f.graphNew(args)
		case "sessionGraph.call":
			return f.graphCall(args)
		case "childSession.create":
			return f.childCreate(args)
		case "childSession.bindExtensions":
			f.binds = append(f.binds, map[string]any{"args": cloneMap(args)})
			return map[string]any{}, ""
		case "childSession.prompt":
			return f.childPrompt(args)
		case "childSession.queue":
			f.queues = append(f.queues, cloneMap(args))
			return map[string]any{}, ""
		case "childSession.abort":
			f.aborts = append(f.aborts, cloneMap(args))
			if f.blockPrompt != nil {
				select {
				case <-f.blockPrompt:
				default:
					close(f.blockPrompt)
				}
			}
			return map[string]any{}, ""
		case "childSession.dispose":
			f.disposes = append(f.disposes, cloneMap(args))
			if f.blockPrompt != nil {
				select {
				case <-f.blockPrompt:
				default:
					close(f.blockPrompt)
				}
			}
			return map[string]any{}, ""
		case "sendMessage":
			return map[string]any{}, ""
		case "ui.setWidget", "ui.notify", "ui.setStatus", "ui.setFooter":
			return map[string]any{}, ""
		}
		return map[string]any{}, ""
	}
}

func cloneMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (f *fakeChildHost) graphNew(args map[string]any) (any, string) {
	kind, _ := args["kind"].(string)
	op, _ := args["op"].(string)
	f.nextHandle++
	handle := "h" + itoa(f.nextHandle)
	switch kind {
	case "SessionManager":
		m := &fakeManager{kind: kind, op: op, dir: f.parentDir}
		raw, _ := args["args"].([]any)
		switch op {
		case "create":
			if len(raw) > 0 {
				m.dir, _ = raw[0].(string)
			}
			if len(raw) > 2 {
				if opt, ok := raw[2].(map[string]any); ok {
					m.id, _ = opt["id"].(string)
				}
			}
			if m.id == "" {
				m.id = "sess-" + handle
			}
			if m.dir == "" {
				m.dir = f.t.TempDir()
			}
			m.file = filepath.Join(m.dir, "2026_"+m.id+".jsonl")
		case "open":
			if len(raw) > 0 {
				m.file, _ = raw[0].(string)
			}
			if len(raw) > 1 {
				if d, ok := raw[1].(string); ok && d != "" {
					m.dir = d
				}
			}
			m.id = strings.TrimSuffix(filepath.Base(m.file), ".jsonl")
			if i := strings.LastIndex(m.id, "_"); i >= 0 {
				m.id = m.id[i+1:]
			}
			f.openFiles = append(f.openFiles, m.file)
		case "inMemory":
			if len(raw) > 0 {
				m.dir, _ = raw[0].(string)
			}
			m.id = "mem-" + handle
		}
		f.managers[handle] = m
		return map[string]any{"handle": handle}, ""
	case "SettingsManager":
		f.managers[handle] = &fakeManager{kind: kind, op: op}
		return map[string]any{"handle": handle}, ""
	case "ModelRuntime":
		f.managers[handle] = &fakeManager{kind: kind, op: op}
		return map[string]any{"handle": handle}, ""
	case "DefaultResourceLoader":
		f.managers[handle] = &fakeManager{kind: kind, op: op}
		return map[string]any{"handle": handle}, ""
	}
	return map[string]any{"handle": handle}, ""
}

func (f *fakeChildHost) graphCall(args map[string]any) (any, string) {
	handle, _ := args["handle"].(string)
	method, _ := args["method"].(string)
	m := f.managers[handle]
	rawArgs, _ := args["args"].([]any)
	if m == nil {
		return nil, "Unknown or released session graph object"
	}
	switch m.kind {
	case "SessionManager":
		switch method {
		case "appendCustomEntry":
			var customType string
			var data any
			if len(rawArgs) > 0 {
				customType, _ = rawArgs[0].(string)
			}
			if len(rawArgs) > 1 {
				data = rawArgs[1]
			}
			entry := map[string]any{"type": "custom", "id": "e" + itoa(len(m.entries)+1), "customType": customType, "data": data}
			m.entries = append(m.entries, entry)
			return "e" + itoa(len(m.entries)), ""
		case "getSessionId":
			return m.id, ""
		case "getCwd":
			return m.dir, ""
		case "getSessionDir":
			return m.dir, ""
		case "getSessionFile":
			if m.file == "" {
				return nil, ""
			}
			return m.file, ""
		case "getEntries":
			if m.entries == nil {
				return []any{}, ""
			}
			return m.entries, ""
		case "getHeader":
			return map[string]any{"id": m.id}, ""
		case "getLeafId":
			return "leaf-1", ""
		case "createBranchedSession":
			if f.forkBranch == "" {
				return nil, "no branch configured"
			}
			m.file = f.forkBranch
			m.id = "branch-9"
			if i := strings.LastIndex(strings.TrimSuffix(filepath.Base(m.file), ".jsonl"), "_"); i >= 0 {
				m.id = strings.TrimSuffix(filepath.Base(m.file), ".jsonl")[i+1:]
			}
			return m.file, ""
		}
	case "SettingsManager":
		switch method {
		case "getDefaultProvider":
			return nil, ""
		case "getDefaultModel":
			return nil, ""
		}
	}
	return map[string]any{}, ""
}

func (f *fakeChildHost) childCreate(args map[string]any) (any, string) {
	f.creates = append(f.creates, cloneMap(args))
	f.childSeq++
	handle, _ := args["sessionManager"].(string)
	m := f.managers[handle]
	id, file := "child-"+itoa(f.childSeq), ""
	if m != nil {
		if m.id != "" {
			id = m.id
		}
		file = m.file
	}
	f.lastChild = id
	model, _ := args["model"].(map[string]any)
	tools := []any{}
	if raw, ok := args["tools"].([]any); ok {
		tools = raw
	}
	return map[string]any{
		"sessionId": id, "sessionFile": file, "model": model,
		"thinkingLevel": args["thinkingLevel"], "activeTools": tools, "systemPrompt": "",
	}, ""
}

func (f *fakeChildHost) childPrompt(args map[string]any) (any, string) {
	f.prompts = append(f.prompts, cloneMap(args))
	text, _ := args["text"].(string)
	id, _ := args["id"].(string)
	if f.blockOnce && f.blockPrompt != nil {
		f.blockOnce = false
		f.mu.Unlock()
		<-f.blockPrompt
		f.mu.Lock()
	}
	answer, stopReason, errMsg := f.promptAnswer(text)
	seq := 1
	event := map[string]any{
		"type": "message_end",
		"message": map[string]any{
			"role": "assistant", "stopReason": stopReason, "errorMessage": errMsg,
			"content": []any{map[string]any{"type": "text", "text": answer}},
		},
	}
	f.h.write(map[string]any{"type": "notify", "notify": map[string]any{
		"method": "childSession.event",
		"args":   map[string]any{"id": id, "seq": seq, "event": event},
	}})
	return map[string]any{"events": seq}, ""
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestSDKChildCreationOptionsAndLifecycle(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"),
		"---\nname: helper\ndescription: Helps\nthinking: high\ntools: read, bash\nsystemPromptMode: replace\n---\n\nYou help.\n")
	withTempHome(t)
	state := map[string]any{
		"settings": map[string]any{"defaultProvider": "testprov", "defaultModel": "default-model"},
	}
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, State: state, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.models["testprov/default-model"] = map[string]any{"provider": "testprov", "id": "default-model"}
	f.activeTools = []string{"read", "bash"}
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "build it"})
	eq(t, failure, "", "tool launch")
	id := asyncRunID(t, raw)
	sub.WaitForRunsToSettle()

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("%d child sessions created, want 1 (host calls: %v)", len(f.creates), callMethods(h))
	}
	create := f.creates[0]
	// Structured model, thinking, tools and resources instead of argv.
	model, _ := create["model"].(map[string]any)
	eq(t, []any{model["provider"], model["id"]}, []any{"testprov", "default-model"}, "configured default model selected for a fresh run")
	eq(t, create["thinkingLevel"], "high", "thinking")
	tools, ok := create["tools"].([]any)
	if !ok || len(tools) != 2 || tools[0] != "read" || tools[1] != "bash" {
		t.Errorf("tools = %#v", create["tools"])
	}
	resources, _ := create["resources"].(map[string]any)
	sp, _ := resources["systemPrompt"].(string)
	if !strings.Contains(sp, "You help.") || !strings.Contains(sp, "Before you complete") {
		t.Errorf("resources.systemPrompt = %q", sp)
	}
	if _, ok := create["sessionManager"]; !ok {
		t.Error("the child session was created without its SessionManager")
	}
	// Provenance custom entry was appended before bindExtensions.
	if len(f.binds) != 1 {
		t.Fatalf("%d bindExtensions calls, want 1", len(f.binds))
	}
	if len(f.managers) == 0 {
		t.Fatal("no session manager created")
	}
	foundProv := false
	for _, m := range f.managers {
		for _, entry := range m.entries {
			if entry["customType"] == "kcode-agent.subagent-provenance" {
				data, _ := entry["data"].(map[string]any)
				if data["runId"] == id && data["parentSessionId"] == "parent-1" && data["role"] == "helper" && data["depth"] == float64(1) {
					foundProv = true
				}
			}
		}
	}
	if !foundProv {
		t.Errorf("provenance entry missing or wrong: %#v", f.managers)
	}
	if len(f.prompts) != 1 || !strings.HasPrefix(f.prompts[0]["text"].(string), "Task: build it") {
		t.Errorf("prompts = %#v", f.prompts)
	}
	// The child session is disposed with session_shutdown semantics on settle.
	if len(f.emits) == 0 || !strings.Contains(mustJSON(f.emits[0]), "session_shutdown") || len(f.disposes) != 1 {
		t.Errorf("dispose: emits=%#v disposes=%#v", f.emits, f.disposes)
	}
}

func callMethods(h *Host) []string {
	names := []string{}
	for _, c := range h.Calls() {
		names = append(names, c.Method)
	}
	return names
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestSDKDefaultModelWinsOverForkedParentSavedModel(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "worker.md"), agentMD("worker", "Worker", "You work."))
	withTempHome(t)
	state := map[string]any{"settings": map[string]any{"defaultProvider": "deepseek", "defaultModel": "deepseek-chat"}}
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, State: state, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.models["deepseek/deepseek-chat"] = map[string]any{"provider": "deepseek", "id": "deepseek-chat"}
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	parentFile := filepath.Join(f.parentDir, "2026_parent-1.jsonl")
	writeFile(t, parentFile, "{\"type\":\"session\",\"id\":\"parent-1\"}\n")
	f.parentFile = parentFile
	// The forked branch carries a saved Kimi model selection.
	branchDir := tmp(t)
	branchFile := filepath.Join(branchDir, "2026_branch-9.jsonl")
	writeFile(t, branchFile, "{\"type\":\"session\",\"id\":\"branch-9\"}\n{\"type\":\"model_change\",\"provider\":\"opencode-go\",\"modelId\":\"kimi-k3.1-pro\"}\n")
	f.forkBranch = branchFile

	// Set the child session dir just as the parent session start would.
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	_, failure := h.Tool("subagent", map[string]any{"agent": "worker", "task": "do it", "context": "fork"})
	eq(t, failure, "", "fork launch")
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("%d child sessions created, want 1", len(f.creates))
	}
	model, _ := f.creates[0]["model"].(map[string]any)
	eq(t, []any{model["provider"], model["id"]}, []any{"deepseek", "deepseek-chat"}, "forked default-tier run selects the host default, not the branch's saved model")
	if len(f.openFiles) == 0 || f.openFiles[len(f.openFiles)-1] != branchFile {
		t.Errorf("the fork did not open the branched session file: %v", f.openFiles)
	}
}

func TestSDKSteerReusesOneChildSession(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })
	blocked := make(chan struct{})
	f.blockPrompt = blocked
	f.blockOnce = true
	f.promptAnswer = func(text string) (string, string, string) { return "answer: " + text, "stop", "" }

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "first"})
	eq(t, failure, "", "launch")
	id := asyncRunID(t, raw)
	// Wait for the prompt to be running.
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.prompts)
		f.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the child never started its prompt")
		}
		time.Sleep(5 * time.Millisecond)
	}
	_, failure = h.Tool("subagent", map[string]any{"action": "steer", "id": id, "message": "join the turn"})
	eq(t, failure, "", "steer while running")
	f.mu.Lock()
	queued := len(f.queues)
	f.mu.Unlock()
	if queued != 1 {
		t.Fatalf("steer did not use childSession.queue: %d", queued)
	}
	close(blocked)
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("active steer created %d child sessions, want 1 reused session", len(f.creates))
	}
	if len(f.queues) != 1 || f.queues[0]["behavior"] != "steer" || f.queues[0]["text"] != "join the turn" {
		t.Errorf("steer queue args: %#v", f.queues)
	}
}

func TestSDKResumeOpensPersistedSession(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	state := map[string]any{"settings": map[string]any{"defaultProvider": "p", "defaultModel": "m"}}
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, State: state, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.models["p/m"] = map[string]any{"provider": "p", "id": "m"}
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "one"})
	eq(t, failure, "", "launch")
	id := asyncRunID(t, raw)
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	firstFile := ""
	for _, m := range f.managers {
		if m.kind == "SessionManager" && m.file != "" {
			firstFile = m.file
		}
	}
	f.mu.Unlock()
	if firstFile == "" {
		t.Fatal("no child session file was created")
	}
	// Resume must reuse the persisted child model (p/m), not re-resolve the tier or
	// accept a model override.
	_, failure = h.Tool("subagent", map[string]any{"action": "resume", "id": id, "message": "again"})
	eq(t, failure, "", "resume")
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 2 {
		t.Fatalf("%d child sessions created, want initial + resume", len(f.creates))
	}
	resumed := f.creates[1]
	model, _ := resumed["model"].(map[string]any)
	eq(t, []any{model["provider"], model["id"]}, []any{"p", "m"}, "resume keeps the persisted child model")
	if len(f.openFiles) == 0 || f.openFiles[len(f.openFiles)-1] != firstFile {
		t.Errorf("resume did not open the persisted session file %q: %v", firstFile, f.openFiles)
	}
	if len(f.prompts) != 2 || f.prompts[1]["text"] != "again" {
		t.Errorf("resume prompt: %#v", f.prompts)
	}
}

func TestSDKProvenanceIsReadInChildSessionInitialization(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	// A child extension instance whose log carries provenance depth=2: it must refuse
	// nesting before starting any child, exactly as an env-provenance RPC child does.
	entries := []any{
		map[string]any{"type": "custom", "customType": "kcode-agent.subagent-provenance",
			"data": map[string]any{"runId": "run-9", "parentSessionId": "parent-9", "role": "oracle", "depth": 2}},
	}
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		if method == "sessionRead" && args["method"] == "getEntries" {
			return entries, ""
		}
		if method == "sessionRead" && args["method"] == "getSessionId" {
			return "child-9", ""
		}
		if method == "sessionRead" && args["method"] == "getSessionDir" {
			return cwd, ""
		}
		if method == "getSessionFile" {
			return map[string]any{"sessionFile": filepath.Join(cwd, "child-9.jsonl")}, ""
		}
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	t.Setenv("PI_SUBAGENT_MAX_DEPTH", "2")
	h.Fire("session_start", map[string]any{"reason": "startup"})
	_, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "t"})
	if !strings.HasPrefix(failure, "Nested subagent call blocked (depth=2, max=2).") {
		t.Fatalf("provenance depth was not read in child initialization: %q", failure)
	}
}

func TestSDKToolNilAndEmptyToolsDistinct(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "parent.md"), agentMD("parent", "Parent", "You work."))
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "none.md"), "---\nname: none\ndescription: None\ntools: []\n---\n\nNo tools.\n")
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		if method == "getActiveTools" {
			return map[string]any{"tools": []string{}}, ""
		}
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	_, failure := h.Tool("subagent", map[string]any{"agent": "parent", "task": "t"})
	eq(t, failure, "", "launch with explicit empty parent tools")
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	create := f.creates[0]
	f.mu.Unlock()
	tools, present := create["tools"]
	if !present {
		t.Errorf("explicit empty parent tool set was dropped (became nil/absent): %#v", create)
	}
	if list, ok := tools.([]any); !ok || len(list) != 0 {
		t.Errorf("tools = %#v, want an explicit empty list", tools)
	}
}

func TestWhoamiRecomputesChildModelPrompt(t *testing.T) {
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	prompt := "# Model policy: reasoning\n\nYou are a reasoning model. Delegate.\n\n# Model policy: default\n\nYou are a default model. Do the work directly.\n"
	run := func(model map[string]any, stale string) string {
		h := StartHost(t, pigkcode.Extension(), HostOptions{Cwd: tmp(t), State: map[string]any{"model": model}})
		raw := h.Fire("before_agent_start", map[string]any{
			"prompt": "hi",
			"systemPromptOptions": map[string]any{
				"appendSystemPrompt": stale,
				"sections":           map[string]any{},
			},
		})
		var reply struct {
			Options map[string]any `json:"_pigPromptOptions"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			t.Fatalf("before_agent_start reply %s: %v", raw, err)
		}
		got, _ := reply.Options["appendSystemPrompt"].(string)
		return got
	}
	defaultPrompt := run(map[string]any{"provider": "openrouter", "id": "deepseek/deepseek-v4.1-flash-1214"}, prompt+"\n# Model identity\n\nkimi-k3.1-pro\n")
	for _, forbidden := range []string{"# Model policy: reasoning", "You are a reasoning model", "kimi", "k3.1"} {
		if strings.Contains(strings.ToLower(defaultPrompt), strings.ToLower(forbidden)) {
			t.Errorf("default child prompt retained %q:\n%s", forbidden, defaultPrompt)
		}
	}
	for _, want := range []string{"# Model policy\n\nYou are a default model", "# Model identity\n\n", "deepseek"} {
		if !strings.Contains(defaultPrompt, want) {
			t.Errorf("default child prompt missing %q:\n%s", want, defaultPrompt)
		}
	}
	reasoningPrompt := run(map[string]any{"provider": "xiaomi", "id": "mimo-v2.6-pro"}, prompt+"\n# Model identity\n\ndeepseek-v4.1-flash-1214\n")
	for _, forbidden := range []string{"You are a default model", "deepseek", "kimi"} {
		if strings.Contains(strings.ToLower(reasoningPrompt), strings.ToLower(forbidden)) {
			t.Errorf("reasoning child prompt retained %q:\n%s", forbidden, reasoningPrompt)
		}
	}
	for _, want := range []string{"# Model policy\n\nYou are a reasoning model", "# Model identity\n\nmimo-v2.6-pro"} {
		if !strings.Contains(reasoningPrompt, want) {
			t.Errorf("reasoning child prompt missing %q:\n%s", want, reasoningPrompt)
		}
	}
}

func TestSDKReasoningTierForkSelectsReasoningModel(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "thinker.md"),
		"---\nname: thinker\ndescription: Thinks\nmodel: reasoning\n---\n\nYou think.\n")
	home := withTempHome(t)
	t.Setenv("PIG_HOME", filepath.Join(home, "pighome"))
	writeFile(t, filepath.Join(home, "pighome", "agent", "extensions", "pig-whoami", "config.json"),
		`{"reasoningModel": "reasoning-prov/rmodel"}`)
	state := map[string]any{"settings": map[string]any{"defaultProvider": "deepseek", "defaultModel": "deepseek-chat"}}
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, State: state, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.models["reasoning-prov/rmodel"] = map[string]any{"provider": "reasoning-prov", "id": "rmodel"}
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	parentFile := filepath.Join(f.parentDir, "2026_parent-1.jsonl")
	writeFile(t, parentFile, "{\"type\":\"session\",\"id\":\"parent-1\"}\n")
	f.parentFile = parentFile
	branchDir := tmp(t)
	branchFile := filepath.Join(branchDir, "2026_branch-9.jsonl")
	writeFile(t, branchFile, "{\"type\":\"session\",\"id\":\"branch-9\"}\n")
	f.forkBranch = branchFile
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	_, failure := h.Tool("subagent", map[string]any{"agent": "thinker", "task": "t", "context": "fork"})
	eq(t, failure, "", "reasoning fork launch")
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("%d children, want 1", len(f.creates))
	}
	model, _ := f.creates[0]["model"].(map[string]any)
	eq(t, []any{model["provider"], model["id"]}, []any{"reasoning-prov", "rmodel"}, "reasoning tier remains the configured reasoning model even when forking")
}

func TestSDKOutputFileIsPersisted(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "writer.md"),
		"---\nname: writer\ndescription: Writes\noutput: report.md\n---\n\nYou write.\n")
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	f.promptAnswer = func(text string) (string, string, string) { return "the report body", "stop", "" }
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	raw, failure := h.Tool("subagent", map[string]any{"agent": "writer", "task": "write"})
	eq(t, failure, "", "launch")
	id := asyncRunID(t, raw)
	sub.WaitForRunsToSettle()
	path := sub.SingleOutputPathFor("parent-1", "report.md", id, f.parentDir)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the SDK child's output file was not persisted at %q: %v", path, err)
	}
	if string(body) != "the report body" {
		t.Errorf("output file body = %q", body)
	}
}

func TestSDKSessionShutdownDisposesLiveChild(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })
	blocked := make(chan struct{})
	f.blockPrompt = blocked
	f.blockOnce = true
	_, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "long"})
	eq(t, failure, "", "launch")
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.prompts)
		f.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("child prompt never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	shutdownDisposed := false
	for _, e := range f.emits {
		if strings.Contains(mustJSON(e), "session_shutdown") {
			shutdownDisposed = true
		}
	}
	if !shutdownDisposed || len(f.disposes) == 0 {
		t.Errorf("session_shutdown did not dispose the live child: emits=%v disposes=%v", mustJSON(f.emits), mustJSON(f.disposes))
	}
}

func TestSDKFollowUpReusesOneChildSession(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "parent-1"
	f.parentDir = tmp(t)
	blocked := make(chan struct{})
	f.blockPrompt = blocked
	f.blockOnce = true
	f.promptAnswer = func(text string) (string, string, string) {
		if strings.HasPrefix(text, "Task:") {
			return "first done", "stop", ""
		}
		return "follow-up done", "stop", ""
	}
	prev := sub.ChildSessionDirFor()
	sub.SetChildSessionDir(f.parentDir)
	t.Cleanup(func() { sub.SetChildSessionDir(prev) })

	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "first"})
	eq(t, failure, "", "launch")
	id := asyncRunID(t, raw)
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.prompts)
		f.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the initial prompt never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	_, failure = h.Tool("subagent", map[string]any{"action": "steer", "id": id, "message": "now follow up", "mode": "follow_up"})
	eq(t, failure, "", "follow_up")
	close(blocked)
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("follow-up created %d child sessions, want the one reused session", len(f.creates))
	}
	if len(f.prompts) != 2 || f.prompts[1]["text"] != "now follow up" {
		t.Errorf("follow-up prompts: %#v", f.prompts)
	}
}

func TestExtensionInstancesIsolateFleetNotifierAndProvenance(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	setup := func(sessionID string) (*Host, *fakeChildHost) {
		var f *fakeChildHost
		h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
			return f.handler()(method, args)
		}})
		f = newFakeChildHost(t, h)
		f.parentSession = sessionID
		f.parentDir = tmp(t)
		f.parentFile = filepath.Join(f.parentDir, "2026_"+sessionID+".jsonl")
		writeFile(t, f.parentFile, "{\"type\":\"session\",\"id\":\""+sessionID+"\"}\n")
		h.Fire("session_start", map[string]any{"reason": "startup"})
		return h, f
	}
	h1, f1 := setup("session-one")
	h2, f2 := setup("session-two")

	_, failure := h1.Tool("subagent", map[string]any{"agent": "helper", "task": "one"})
	eq(t, failure, "", "h1 launch")
	sub.WaitForRunsToSettle()
	f2.mu.Lock()
	if len(f2.creates) != 0 {
		t.Errorf("h1's launch created a child in h2's host")
	}
	f2.mu.Unlock()
	rawStatus, _ := h2.Tool("subagent", map[string]any{"action": "status"})
	if text := toolContent(t, rawStatus); !strings.Contains(text, "No active async runs.") {
		t.Errorf("h2 sees h1's fleet: %s", text)
	}

	_, failure = h2.Tool("subagent", map[string]any{"agent": "helper", "task": "two"})
	eq(t, failure, "", "h2 launch")
	sub.WaitForRunsToSettle()
	// Wait for the debounced completion notice to reach each host's own sender.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(h1.CallsTo("sendMessage")) > 0 && len(h2.CallsTo("sendMessage")) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	n1, n2 := h1.CallsTo("sendMessage"), h2.CallsTo("sendMessage")
	if len(n1) != 1 || len(n2) != 1 {
		t.Fatalf("completion senders not isolated: h1=%d h2=%d", len(n1), len(n2))
	}
	if !strings.Contains(mustJSON(n1[0].Args), "one") || strings.Contains(mustJSON(n1[0].Args), "two") {
		t.Errorf("h1 got the wrong completion: %v", n1[0].Args)
	}
	if !strings.Contains(mustJSON(n2[0].Args), "two") || strings.Contains(mustJSON(n2[0].Args), "one") {
		t.Errorf("h2 got the wrong completion: %v", n2[0].Args)
	}
	f1.mu.Lock()
	f2.mu.Lock()
	defer f1.mu.Unlock()
	defer f2.mu.Unlock()
	if len(f1.creates) != 1 || len(f2.creates) != 1 {
		t.Errorf("child sessions crossed hosts: h1=%d h2=%d", len(f1.creates), len(f2.creates))
	}
	// Each child's provenance names its own immediate parent session.
	checkProv := func(f *fakeChildHost, parent string) {
		for _, m := range f.managers {
			for _, e := range m.entries {
				if e["customType"] == "kcode-agent.subagent-provenance" {
					d, _ := e["data"].(map[string]any)
					if d["parentSessionId"] == parent {
						return
					}
				}
			}
		}
		t.Errorf("no provenance naming parent %s", parent)
	}
	checkProv(f1, "session-one")
	checkProv(f2, "session-two")
}

func TestSDKResumeFromRestoredSidecarV2(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = "s-restore"
	f.parentDir = tmp(t)
	f.parentFile = filepath.Join(f.parentDir, "2026_s-restore.jsonl")
	writeFile(t, f.parentFile, "{\"type\":\"session\",\"id\":\"s-restore\"}\n")
	childFile := filepath.Join(f.parentDir, "2026_child-7.jsonl")
	writeFile(t, childFile, "{\"type\":\"session\",\"id\":\"child-7\"}\n")
	f.mu.Lock()
	f.managers["existing"] = &fakeManager{kind: "SessionManager", op: "open", id: "child-7", file: childFile, dir: f.parentDir}
	f.mu.Unlock()
	writeFile(t, filepath.Join(f.parentDir, "s-restore.subagents.json"), `{
  "version": 2, "session": "s-restore", "next": 8,
  "runs": [{
    "id": "run-7", "mode": "single", "name": "helper", "task": "old", "cwd": "`+strings.ReplaceAll(cwd, "\\", "\\\\")+`",
    "endedAt": "2026-11-21T06:18:36Z", "turnNotice": "Background task",
    "sessionDir": "`+strings.ReplaceAll(f.parentDir, "\\", "\\\\")+`", "sessionId": "child-7",
    "sessionFile": "`+strings.ReplaceAll(childFile, "\\", "\\\\")+`",
    "launch": {"backend":"sdk","agent":"helper","cwd":"`+strings.ReplaceAll(cwd, "\\", "\\\\")+`",
      "model":{"provider":"persisted","id":"model"},"sessionDir":"`+strings.ReplaceAll(f.parentDir, "\\", "\\\\")+`",
      "sessionId":"child-7","sessionFile":"`+strings.ReplaceAll(childFile, "\\", "\\\\")+`"},
    "steps": [{"agent":"helper","task":"old","state":"paused"}]
  }]
}`)
	h.Fire("session_start", map[string]any{"reason": "resume"})
	_, failure := h.Tool("subagent", map[string]any{"action": "resume", "id": "run-7", "message": "continue"})
	eq(t, failure, "", "resume the restored v2 run")
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.creates) != 1 {
		t.Fatalf("%d child sessions created, want 1", len(f.creates))
	}
	model, _ := f.creates[0]["model"].(map[string]any)
	eq(t, []any{model["provider"], model["id"]}, []any{"persisted", "model"}, "restored resume keeps the persisted model")
	if len(f.openFiles) == 0 || f.openFiles[len(f.openFiles)-1] != childFile {
		t.Errorf("restored resume did not open %q: %v", childFile, f.openFiles)
	}
	if len(f.prompts) != 1 || f.prompts[0]["text"] != "continue" {
		t.Errorf("prompts: %#v", f.prompts)
	}
}

func setupParentSessionHost(t *testing.T, cwd, sessionID string) (*Host, *fakeChildHost) {
	t.Helper()
	var f *fakeChildHost
	h := StartHost(t, NewTestExtension(), HostOptions{Cwd: cwd, OnCallValue: func(method string, args map[string]any) (any, string) {
		return f.handler()(method, args)
	}})
	f = newFakeChildHost(t, h)
	f.parentSession = sessionID
	f.parentDir = tmp(t)
	f.parentFile = filepath.Join(f.parentDir, "2026_"+sessionID+".jsonl")
	writeFile(t, f.parentFile, "{\"type\":\"session\",\"id\":\""+sessionID+"\"}\n")
	return h, f
}

func TestSDKSessionReplacementRearmsRuntime(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	h, f := setupParentSessionHost(t, cwd, "replacement")
	f.promptAnswer = func(text string) (string, string, string) { return "ok: " + text, "stop", "" }
	before := sub.RuntimeCountForTest()
	h.Fire("session_start", map[string]any{"reason": "startup"})
	if sub.RuntimeCountForTest() != before+1 {
		t.Fatalf("runtime not registered on session_start: before=%d after=%d", before, sub.RuntimeCountForTest())
	}
	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "first"})
	eq(t, failure, "", "first launch")
	id := asyncRunID(t, raw)
	sub.WaitForRunsToSettle()
	status, _ := h.Tool("subagent", map[string]any{"action": "status", "id": id})
	if text := toolContent(t, status); !strings.Contains(text, "State: complete") {
		t.Fatalf("first session run = %s", text)
	}
	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
	if sub.RuntimeCountForTest() != before {
		t.Fatalf("runtime not removed on shutdown: before=%d after=%d", before, sub.RuntimeCountForTest())
	}
	if afterRestart := sub.RuntimeCountForTest(); afterRestart != before {
		t.Fatalf("unexpected runtime count after shutdown: %d", afterRestart)
	}
	// Replacement session reuses the same extension instance: fresh prompt must
	// not be cancelled by the prior generation's cancelled session context.
	h.Fire("session_start", map[string]any{"reason": "new"})
	if sub.RuntimeCountForTest() != before+1 {
		t.Fatalf("runtime not re-registered on replacement session_start: before=%d after=%d", before, sub.RuntimeCountForTest())
	}
	raw, failure = h.Tool("subagent", map[string]any{"agent": "helper", "task": "second"})
	eq(t, failure, "", "replacement launch")
	id = asyncRunID(t, raw)
	sub.WaitForRunsToSettle()
	status, _ = h.Tool("subagent", map[string]any{"action": "status", "id": id})
	if text := toolContent(t, status); !strings.Contains(text, "State: complete") || !strings.Contains(text, "ok: Task: second") {
		t.Fatalf("replacement session run was cancelled or failed: %s", text)
	}
	f.mu.Lock()
	creates := len(f.creates)
	f.mu.Unlock()
	if creates != 2 {
		t.Fatalf("replacement session created %d children, want 2", creates)
	}
}

func TestFreshExtensionDoesNotRegisterRuntimeBeforeSessionStart(t *testing.T) {
	before := sub.RuntimeCountForTest()
	_ = sub.NewTestExtension()
	if got := sub.RuntimeCountForTest(); got != before {
		t.Fatalf("constructing an extension registered a runtime: before=%d after=%d", before, got)
	}
}

func TestSDKDelayedChildCreationAcrossReplacementDoesNotLeakHandle(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	h, f := setupParentSessionHost(t, cwd, "delayed-replacement")
	h.Fire("session_start", map[string]any{"reason": "startup"})
	blockCreate := make(chan struct{})
	f.mu.Lock()
	f.blockCreate = blockCreate
	f.blockCreateOnce = true
	f.mu.Unlock()
	released := false
	release := func() {
		if !released {
			released = true
			close(blockCreate)
		}
	}
	t.Cleanup(release)

	_, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "old"})
	eq(t, failure, "", "old launch")
	waitForHostCall(t, h, "childSession.create", 2*time.Second)

	// Replace the logical session while the old child's creation is blocked.
	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
	h.Fire("session_start", map[string]any{"reason": "new"})
	release()

	deadline := time.Now().Add(3 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.disposes)
		f.mu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("late stale child handle was not disposed")
		}
		time.Sleep(5 * time.Millisecond)
	}

	f.mu.Lock()
	for _, p := range f.prompts {
		if text, _ := p["text"].(string); strings.Contains(text, "Task: old") {
			f.mu.Unlock()
			t.Fatalf("stale old child started a prompt after replacement: %v", p)
		}
	}
	f.mu.Unlock()

	// The replacement session's own child creation still works normally.
	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "new"})
	eq(t, failure, "", "new launch")
	_ = asyncRunID(t, raw)
	sub.WaitForRunsToSettle()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.disposes) == 0 {
		t.Fatal("stale late child was never disposed")
	}
	newPrompted := false
	for _, p := range f.prompts {
		if text, _ := p["text"].(string); strings.Contains(text, "Task: new") {
			newPrompted = true
		}
	}
	if !newPrompted {
		t.Fatalf("replacement session prompt missing: %v", f.prompts)
	}
}

func waitForHostCall(t *testing.T, h *Host, method string, timeout time.Duration) []HostCall {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if calls := h.CallsTo(method); len(calls) > 0 {
			return calls
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s host call within %s", method, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSDKBlockDisposeIsBoundedBeforeCompletionNotice(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	h, f := setupParentSessionHost(t, cwd, "blocked-dispose")
	h.Fire("session_start", map[string]any{"reason": "startup"})
	block := make(chan struct{})
	f.mu.Lock()
	f.blockEmit = block
	f.mu.Unlock()
	// Make the child session dispose path block in session_shutdown (emit never replies).
	t.Cleanup(func() { close(block) })
	start := time.Now()
	raw, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "t"})
	eq(t, failure, "", "launch")
	_ = asyncRunID(t, raw)
	calls := waitForHostCall(t, h, "sendMessage", 5*time.Second)
	if len(calls) == 0 {
		t.Fatal("no completion notice arrived")
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("blocking child dispose held completion for %v", elapsed)
	}
	// Normal completion ordering is preserved: session_shutdown emit (dispose)
	// precedes the completion notification even when dispose is bounded.
	emitIndex, messageIndex := -1, -1
	for i, c := range h.Calls() {
		if c.Method == "childSession.emit" && emitIndex < 0 {
			emitIndex = i
		}
		if c.Method == "sendMessage" && messageIndex < 0 {
			messageIndex = i
		}
	}
	if emitIndex < 0 || messageIndex < 0 || emitIndex > messageIndex {
		t.Fatalf("completion notice preceded dispose: emit=%d message=%d", emitIndex, messageIndex)
	}
}

func TestSDKParentShutdownDisposesChildrenConcurrently(t *testing.T) {
	cwd := tmp(t)
	writeFile(t, filepath.Join(cwd, ".pi", "agents", "helper.md"), agentMD("helper", "Helps", "You help."))
	withTempHome(t)
	h, f := setupParentSessionHost(t, cwd, "concurrent-shutdown")
	h.Fire("session_start", map[string]any{"reason": "startup"})
	blockPrompt := make(chan struct{})
	blockEmit := make(chan struct{})
	f.mu.Lock()
	f.blockPrompt = blockPrompt
	f.blockEmit = blockEmit
	f.mu.Unlock()
	t.Cleanup(func() {
		select {
		case <-blockPrompt:
		default:
			close(blockPrompt)
		}
		select {
		case <-blockEmit:
		default:
			close(blockEmit)
		}
	})
	_, failure := h.Tool("subagent", map[string]any{"agent": "helper", "task": "one"})
	eq(t, failure, "", "launch one")
	_, failure = h.Tool("subagent", map[string]any{"agent": "helper", "task": "two"})
	eq(t, failure, "", "launch two")
	deadline := time.Now().Add(3 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.prompts)
		f.mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("children did not start: %d prompts", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	h.Fire("session_shutdown", map[string]any{"reason": "quit"})
	elapsed := time.Since(start)
	// Two stuck child session_shutdown handlers must cost about one disposal
	// timeout (childDisposeTimeout=1s), not two sequential timeouts.
	if elapsed > 1700*time.Millisecond {
		t.Fatalf("parent shutdown disposed children sequentially: %v", elapsed)
	}
}
