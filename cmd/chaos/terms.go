package main

import (
	"context"
	"sync"
	"time"
)

// termWatcher polls every node's status while the run lasts and keeps what the
// final logs cannot say: the highest term any node reported, and which terms
// had a node reporting itself leader. A leader that lived less than one poll
// is missed, so the count of leader terms is a lower bound; the terms in the
// final log (result.logTerms) are exact for leaders that committed anything.
type termWatcher struct {
	cl     *cluster
	period time.Duration

	mu          sync.Mutex
	first, high uint64
	leaderTerms map[uint64]bool
}

func newTermWatcher(cl *cluster, period time.Duration) *termWatcher {
	return &termWatcher{cl: cl, period: period, leaderTerms: map[uint64]bool{}}
}

func (w *termWatcher) run(ctx context.Context) {
	for {
		for _, st := range w.cl.statuses(ctx, 300*time.Millisecond) {
			w.observe(st.State, st.Term)
		}
		if !sleepCtx(ctx, w.period) {
			return
		}
	}
}

func (w *termWatcher) observe(state string, term uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.first == 0 {
		w.first = term
	}
	w.high = max(w.high, term)
	if state == "leader" {
		w.leaderTerms[term] = true
	}
}

// snapshot returns the term at the first poll, the highest term seen, and how
// many distinct terms had a leader.
func (w *termWatcher) snapshot() (first, high uint64, leaders int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.first, w.high, len(w.leaderTerms)
}
