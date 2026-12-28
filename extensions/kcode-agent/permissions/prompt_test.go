package permissions

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdk "github.com/MichaelKinsy/PiG/extensions/sdk"
)

// An unanswered prompt denies after the timeout, with a reason that names
// the wait: the dialog that nobody answers must neither approve anything nor
// leave the shell's ask without an answer to report.
func TestPromptTimeoutDeniesWithoutAnAnswer(t *testing.T) {
	nobody := func() (bool, string) {
		select {} // a dialog left open forever
	}
	allow, reason := withPromptTimeout(50*time.Millisecond, nobody)
	if allow {
		t.Fatal("an unanswered prompt approved")
	}
	if !strings.Contains(reason, "timed out after") || !strings.Contains(reason, "50ms") {
		t.Errorf("deny reason %q does not name the timeout", reason)
	}
}

// A prompt answered inside the timeout keeps its own answer, approval or
// denial with its reason — the timeout only decides when nobody has spoken.
func TestPromptAnswerWinsInsideTheTimeout(t *testing.T) {
	allow, reason := withPromptTimeout(time.Second, func() (bool, string) { return true, "" })
	if !allow || reason != "" {
		t.Errorf("approval: got (%v, %q), want (true, \"\")", allow, reason)
	}
	allow, reason = withPromptTimeout(time.Second, func() (bool, string) { return false, "not this one" })
	if allow || reason != "not this one" {
		t.Errorf("denial: got (%v, %q), want (false, \"not this one\")", allow, reason)
	}
}

// A dialog that answers only after the timeout has already denied is
// ignored: its late answer lands in a buffered channel nobody reads.
func TestPromptLateAnswerChangesNothing(t *testing.T) {
	late := func() (bool, string) {
		time.Sleep(80 * time.Millisecond)
		return true, ""
	}
	allow, reason := withPromptTimeout(20*time.Millisecond, late)
	if allow {
		t.Fatal("a late approval overruled the timeout")
	}
	if !strings.Contains(reason, "timed out after") {
		t.Errorf("deny reason %q does not name the timeout", reason)
	}
	time.Sleep(100 * time.Millisecond) // let the late answer land where it cannot be read
}

// The timeout comes from `promptTimeoutSeconds` in sandbox.json beside the
// mode: missing or broken shapes mean the default, and a value that would
// outlive the shell's own ask deadline clamps to the cap, so the prompt
// always answers deny before the shell fails closed on its own.
func TestLoadPromptTimeout(t *testing.T) {
	home := t.TempDir()
	t.Setenv("PIG_HOME", home)
	path := filepath.Join(home, "agent", "sandbox.json")
	write := func(body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if got := loadPromptTimeout(sdk.Context{}); got != defaultPromptTimeout {
		t.Errorf("no file: got %s, want %s", got, defaultPromptTimeout)
	}
	for _, c := range []struct {
		body string
		want time.Duration
	}{
		{`{"promptTimeoutSeconds": 30}`, 30 * time.Second},
		{`{"promptTimeoutSeconds": 30, "mode": "read-only"}`, 30 * time.Second},
		{`{"promptTimeoutSeconds": 0}`, defaultPromptTimeout},
		{`{"promptTimeoutSeconds": -5}`, defaultPromptTimeout},
		{`{"promptTimeoutSeconds": 9999}`, maxPromptTimeout},
		{`{"promptTimeoutSeconds": "30"}`, defaultPromptTimeout},
		{`{"promptTimeoutSeconds": 1.5}`, defaultPromptTimeout},
		{`{"mode": "read-only"}`, defaultPromptTimeout},
		{`{not json`, defaultPromptTimeout},
	} {
		write(c.body)
		if got := loadPromptTimeout(sdk.Context{}); got != c.want {
			t.Errorf("%s: got %s, want %s", c.body, got, c.want)
		}
	}
	if maxPromptTimeout >= 300*time.Second {
		t.Errorf("maxPromptTimeout %s must stay below the shell's 300s ask deadline", maxPromptTimeout)
	}
	if defaultPromptTimeout >= maxPromptTimeout {
		t.Errorf("defaultPromptTimeout %s must be under the cap %s", defaultPromptTimeout, maxPromptTimeout)
	}
}
