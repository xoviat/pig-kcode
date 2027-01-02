// Package provenance carries a delegated child's session provenance without process-local
// environment mutation. New SDK child sessions persist it in their session log (a
// SessionManager parent header plus a non-model custom entry); legacy RPC children keep
// the PIG_PARENT_SESSION / PIG_SUBAGENT* environment variables and are read as a fallback.
package provenance

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// EntryType is the custom entry's customType. It is non-model data: it never enters the
// model context and is only read by the child extension during session initialization.
const EntryType = "kcode-agent.subagent-provenance"

// Provenance is the delegated child's identity: the run that launched it, the immediate
// parent session, its role (agent name), and its nesting depth (1 for a root child).
type Provenance struct {
	RunID           string `json:"runId,omitempty"`
	ParentSessionID string `json:"parentSessionId,omitempty"`
	Role            string `json:"role,omitempty"`
	Depth           int    `json:"depth,omitempty"`
}

// Data returns the custom entry's JSON object.
func (p Provenance) Data() map[string]any {
	return map[string]any{
		"runId":           p.RunID,
		"parentSessionId": p.ParentSessionID,
		"role":            p.Role,
		"depth":           p.Depth,
	}
}

// Append records p as a non-model custom entry on manager.
func Append(manager sdk.SessionManager, p Provenance) error {
	_, err := manager.AppendCustomEntry(EntryType, p.Data())
	return err
}

// Read reads the last provenance entry from ctx's session log. A session without one is
// not a delegated child: found is false and err is nil.
func Read(ctx sdk.Context) (Provenance, bool, error) {
	entries, err := ctx.SessionManager().GetEntries()
	if err != nil {
		return Provenance{}, false, err
	}
	return fromEntries(entries)
}

// ReadOrEnv reads provenance from the session log, falling back to the legacy RPC child
// environment. The fallback keeps old RPC children (and tests that set the variables)
// working while SDK children carry no per-child environment mutation.
func ReadOrEnv(ctx sdk.Context) Provenance {
	if p, found, err := Read(ctx); err == nil && found {
		return p
	}
	return FromEnv(os.Getenv)
}

// FromEnv reads the legacy RPC child environment.
func FromEnv(getenv func(string) string) Provenance {
	p := Provenance{
		ParentSessionID: strings.TrimSpace(getenv("PIG_PARENT_SESSION")),
		Role:            strings.TrimSpace(getenv("PIG_AGENT_ROLE")),
	}
	if depth, ok := intValue(getenv("PIG_SUBAGENT_DEPTH")); ok {
		p.Depth = depth
	} else if strings.TrimSpace(getenv("PIG_SUBAGENT")) != "" {
		p.Depth = 1
	}
	return p
}

// fromEntries finds the last custom provenance entry. The host returns custom entry data
// as a decoded object; raw JSON is accepted too so a file-backed session reads the same.
func fromEntries(entries []map[string]any) (Provenance, bool, error) {
	var p Provenance
	found := false
	for _, entry := range entries {
		if entry == nil || entry["type"] != "custom" || entry["customType"] != EntryType {
			continue
		}
		decoded, ok := decodeData(entry["data"])
		if !ok {
			continue
		}
		var next Provenance
		if runID, ok := decoded["runId"].(string); ok {
			next.RunID = runID
		}
		if parent, ok := decoded["parentSessionId"].(string); ok {
			next.ParentSessionID = parent
		}
		if role, ok := decoded["role"].(string); ok {
			next.Role = role
		}
		if depth, ok := intValue(decoded["depth"]); ok {
			next.Depth = depth
		}
		p, found = next, true
	}
	return p, found, nil
}

func decodeData(raw any) (map[string]any, bool) {
	switch value := raw.(type) {
	case map[string]any:
		return value, true
	case string:
		var decoded map[string]any
		if json.Unmarshal([]byte(value), &decoded) == nil && decoded != nil {
			return decoded, true
		}
	case json.RawMessage:
		var decoded map[string]any
		if json.Unmarshal(value, &decoded) == nil && decoded != nil {
			return decoded, true
		}
	case []byte:
		var decoded map[string]any
		if json.Unmarshal(value, &decoded) == nil && decoded != nil {
			return decoded, true
		}
	}
	return nil, false
}

func intValue(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case float64:
		if n == float64(int(n)) {
			return int(n), true
		}
	case json.Number:
		i, err := n.Int64()
		if err == nil {
			return int(i), true
		}
	case string:
		if i, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return i, true
		}
	}
	return 0, false
}
