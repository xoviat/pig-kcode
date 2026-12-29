package pi_subagents

import (
	"testing"
	"time"
)

type blockingRPCStopper struct{ release chan struct{} }

func (s blockingRPCStopper) Stop() { <-s.release }

func TestRPCStopIsBounded(t *testing.T) {
	old := rpcStopTimeout
	rpcStopTimeout = 20 * time.Millisecond
	t.Cleanup(func() { rpcStopTimeout = old })
	stopper := blockingRPCStopper{release: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		stopRPCClient(stopper)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RPC shutdown waited indefinitely for the client")
	}
	close(stopper.release)
}
