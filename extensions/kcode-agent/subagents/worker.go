package pi_subagents

import "sync"

// workerToken is one run's hold on the parent session's keep-awake worker
// reason. Release is idempotent: the run's terminal notice, session
// replacement and shutdown can all reach it.
type workerToken struct {
	gen     uint64
	once    sync.Once
	release func()
}

func (t *workerToken) releaseHold() {
	if t == nil {
		return
	}
	t.once.Do(func() {
		if t.release != nil {
			t.release()
		}
	})
}

// acquireWorkerHold takes the parent session's worker hold for run. It is
// called before the async child goroutine/session starts, so the parent is
// already holding the machine while the child runs and when the child's own
// pwr session_shutdown drops its hold. The token is instance-local and keyed
// by the run: a repeated call for the same run is a no-op, and a run from a
// replaced generation cannot acquire a new hold.
func (rt *subagentRuntime) acquireWorkerHold(run *runRecord) {
	if rt == nil || run == nil {
		return
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.generation != run.sessionGen {
		return
	}
	if rt.workers == nil {
		rt.workers = map[*runRecord]*workerToken{}
	}
	if _, held := rt.workers[run]; held {
		return
	}
	var release func()
	if rt.wake != nil {
		release = rt.wake.AcquireWorker()
	}
	rt.workers[run] = &workerToken{gen: run.sessionGen, release: release}
}

// releaseWorkerHold drops run's worker hold once its terminal completion
// notice has been queued or sent (or immediately when no notice is required).
func (rt *subagentRuntime) releaseWorkerHold(run *runRecord) {
	if rt == nil || run == nil {
		return
	}
	rt.mu.Lock()
	token := rt.workers[run]
	if token != nil {
		delete(rt.workers, run)
	}
	rt.mu.Unlock()
	token.releaseHold()
}

// detachWorkerHoldsLocked removes every worker token that does not belong to
// keepGen and returns them for release outside the lock. Callers hold rt.mu.
// A newer generation's hold is never detached.
func (rt *subagentRuntime) detachWorkerHoldsLocked(keepGen uint64) []*workerToken {
	var tokens []*workerToken
	for run, token := range rt.workers {
		if token.gen == keepGen {
			continue
		}
		delete(rt.workers, run)
		tokens = append(tokens, token)
	}
	return tokens
}

func releaseWorkerTokens(tokens []*workerToken) {
	for _, token := range tokens {
		token.releaseHold()
	}
}
