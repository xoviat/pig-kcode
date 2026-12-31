package link

import (
	"testing"
	"time"
)

func TestPolicySubscriptionReceivesParentBroadcasts(t *testing.T) {
	t.Cleanup(Stop)
	if err := Start("policy-parent-session"); err != nil {
		t.Fatal(err)
	}
	got := make(chan map[string]any, 2)
	off := On("agent:permission.policy-update", func(data any) {
		if m, ok := data.(map[string]any); ok {
			got <- m
		}
	})
	defer off()

	sub, err := SubscribeParentPolicy("policy-parent-session", "policy-child-session")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Close()

	payload := map[string]any{"mode": "danger-full-access", "revision": 3}
	if err := BroadcastToChildSubscribers("agent:permission.policy-update", payload); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	select {
	case data := <-got:
		if data["mode"] != "danger-full-access" {
			t.Fatalf("policy update = %v", data)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("policy subscriber received no update")
	}
}

func TestPolicySubscriptionDoesNotReplaceChildOperationConnection(t *testing.T) {
	t.Cleanup(Stop)
	if err := Start("policy-op-parent"); err != nil {
		t.Fatal(err)
	}
	sub, err := SubscribeParentPolicy("policy-op-parent", "policy-op-child")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	// A request connection and a policy connection share the session id with a
	// child's normal operation link; neither may consume the other's slot.
	off := OnOperation("policy-op", func(child string, _ map[string]any) (any, error) {
		return child, nil
	})
	defer off()
	answer, err := RequestParent("policy-op-parent", "policy-op-child", "policy-op", nil, time.Second)
	if err != nil || answer != "policy-op-child" {
		t.Fatalf("request parent = (%v, %v)", answer, err)
	}
}
