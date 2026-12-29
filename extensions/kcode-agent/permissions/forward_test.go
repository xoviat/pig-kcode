package permissions

import (
	"testing"
	"time"

	"github.com/xoviat/pig-kcode/link"
)

func TestForwardPermissionAskUsesParentAgent(t *testing.T) {
	t.Cleanup(link.Stop)
	if err := link.Start("permission-parent"); err != nil {
		t.Fatal(err)
	}
	off := link.OnOperation(parentAskOperation, func(child string, request map[string]any) (any, error) {
		if child != "child-session" {
			t.Errorf("child session = %q", child)
		}
		if request["title"] != "Allow the build?" {
			t.Errorf("title = %v", request["title"])
		}
		return map[string]any{"allow": true, "reason": "approved by parent"}, nil
	})
	defer off()
	allow, reason := forwardPermissionAsk("permission-parent", "child-session", map[string]any{
		"id": "ask-1", "title": "Allow the build?",
	})
	if !allow || reason != "approved by parent" {
		t.Fatalf("parent verdict = (%v, %q)", allow, reason)
	}
}

func TestForwardPermissionAskFailsClosed(t *testing.T) {
	t.Run("unreachable parent", func(t *testing.T) {
		allow, reason := forwardPermissionAsk("missing-parent", "child", nil)
		if allow || reason == "" {
			t.Fatalf("unreachable parent = (%v, %q)", allow, reason)
		}
	})
	t.Run("malformed verdict", func(t *testing.T) {
		t.Cleanup(link.Stop)
		if err := link.Start("malformed-parent"); err != nil {
			t.Fatal(err)
		}
		off := link.OnOperation(parentAskOperation, func(string, map[string]any) (any, error) {
			return map[string]any{"allow": "yes"}, nil
		})
		defer off()
		allow, reason := forwardPermissionAsk("malformed-parent", "child", nil)
		if allow || reason != "parent permission prompt returned a malformed verdict" {
			t.Fatalf("malformed verdict = (%v, %q)", allow, reason)
		}
	})
}

func TestParentAskOperationDoesNotBlockOtherRequestConnections(t *testing.T) {
	t.Cleanup(link.Stop)
	if err := link.Start("concurrent-parent"); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	off := link.OnOperation(parentAskOperation, func(_ string, request map[string]any) (any, error) {
		if request["title"] == "slow" {
			<-release
		}
		return map[string]any{"allow": true}, nil
	})
	defer off()
	slow := make(chan struct{})
	go func() {
		_, _ = forwardPermissionAsk("concurrent-parent", "slow-child", map[string]any{"title": "slow"})
		close(slow)
	}()
	fast := make(chan struct{})
	go func() {
		allow, _ := forwardPermissionAsk("concurrent-parent", "fast-child", map[string]any{"title": "fast"})
		if allow {
			close(fast)
		}
	}()
	select {
	case <-fast:
	case <-time.After(time.Second):
		t.Fatal("one parent prompt blocked an independent request connection")
	}
	close(release)
	select {
	case <-slow:
	case <-time.After(time.Second):
		t.Fatal("released prompt did not finish")
	}
}
