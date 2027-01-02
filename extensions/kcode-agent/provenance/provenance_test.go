package provenance

import "testing"

func TestFromEnvReadsLegacyProvenance(t *testing.T) {
	env := map[string]string{
		"PIG_PARENT_SESSION": "parent-1",
		"PIG_SUBAGENT":       "1",
		"PIG_SUBAGENT_DEPTH": "2",
		"PIG_AGENT_ROLE":     "scout",
	}
	p := FromEnv(func(k string) string { return env[k] })
	if p.ParentSessionID != "parent-1" || p.Depth != 2 || p.Role != "scout" {
		t.Fatalf("FromEnv = %+v", p)
	}
	env = map[string]string{"PIG_SUBAGENT": "1"}
	if got := FromEnv(func(k string) string { return env[k] }); got.Depth != 1 {
		t.Fatalf("PIG_SUBAGENT alone should be depth 1: %+v", got)
	}
}

func TestDataAndEntryDecode(t *testing.T) {
	p := Provenance{RunID: "run-3", ParentSessionID: "parent-2", Role: "worker", Depth: 1}
	entries := []map[string]any{
		{"type": "custom", "customType": EntryType, "data": p.Data()},
	}
	got, found, err := fromEntries(entries)
	if err != nil || !found || got != p {
		t.Fatalf("fromEntries = (%+v, %v, %v), want %+v", got, found, err, p)
	}
	// JSON raw data (a file-backed session) and multiple entries: the last wins.
	entries = append(entries, map[string]any{
		"type": "custom", "customType": EntryType,
		"data": []byte(`{"runId":"run-4","parentSessionId":"parent-3","role":"oracle","depth":2}`),
	})
	got, found, err = fromEntries(entries)
	if err != nil || !found || got.RunID != "run-4" || got.Depth != 2 || got.Role != "oracle" {
		t.Fatalf("raw entry = (%+v, %v, %v)", got, found, err)
	}
	if _, found, _ := fromEntries([]map[string]any{{"type": "custom", "customType": "other"}}); found {
		t.Fatal("a foreign custom entry was read as provenance")
	}
}
