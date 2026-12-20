package sim

import (
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

// chainOf builds a valid chained log whose entry i has term terms[i] and a
// payload derived from salt, so two logs with the same terms but different
// salts hold different entries.
func chainOf(salt byte, terms ...uint64) []raft.Entry {
	var out []raft.Entry
	var prev raft.Hash
	for i, t := range terms {
		e := raft.NewEntry(prev, t, uint64(i+1), []byte{salt, byte(i)})
		out = append(out, e)
		prev = e.Hash
	}
	return out
}

func wantViolation(t *testing.T, v *Violation, inv string) {
	t.Helper()
	if v == nil {
		t.Fatalf("expected a %q violation, got none", inv)
	}
	if v.Invariant != inv {
		t.Fatalf("got %q violation (%s), want %q", v.Invariant, v.Detail, inv)
	}
}

func wantClean(t *testing.T, v *Violation) {
	t.Helper()
	if v != nil {
		t.Fatalf("unexpected violation: %v", v)
	}
}

// The checkers are the oracle of every simulated run, so they get their own
// tests: each must stay quiet on a legal history and fire on a hand-built
// illegal one.

func TestElectionSafety(t *testing.T) {
	var c checker
	log := chainOf(0, 1)
	wantClean(t, c.observeLeader(1, 1, log))
	wantClean(t, c.observeLeader(1, 1, log)) // the same leader seen again is fine
	wantClean(t, c.observeLeader(2, 2, log))
	wantViolation(t, c.observeLeader(3, 2, log), InvElectionSafety)
}

func TestLeaderCompleteness(t *testing.T) {
	full := chainOf(0, 1, 1, 2)
	var c checker
	wantClean(t, c.observeCommit(1, 2, 1, 3, full, nil)) // entries 1-3 committed in term 2

	t.Run("later leader holding the prefix is fine", func(t *testing.T) {
		cc := c
		wantClean(t, cc.observeLeader(2, 3, full))
	})
	t.Run("later leader missing a committed entry", func(t *testing.T) {
		cc := c
		wantViolation(t, cc.observeLeader(2, 3, full[:2]), InvLeaderComplete)
	})
	t.Run("later leader with a different entry at a committed index", func(t *testing.T) {
		cc := c
		wantViolation(t, cc.observeLeader(2, 3, chainOf(9, 1, 1, 2)), InvLeaderComplete)
	})
	t.Run("a leader of the committing term itself is not required to differ", func(t *testing.T) {
		cc := c
		wantClean(t, cc.observeLeader(1, 2, full))
	})
	t.Run("commit observed after a later leader already exists", func(t *testing.T) {
		var cc checker
		leaders := []leaderView{{id: 2, term: 5, log: full[:1]}}
		wantViolation(t, cc.observeCommit(1, 2, 1, 3, full, leaders), InvLeaderComplete)
	})
}

func TestCommittedEntriesAgree(t *testing.T) {
	var c checker
	wantClean(t, c.observeCommit(1, 1, 1, 2, chainOf(0, 1, 1), nil))
	wantClean(t, c.observeCommit(2, 1, 1, 2, chainOf(0, 1, 1), nil))
	wantViolation(t, c.observeCommit(3, 1, 1, 2, chainOf(7, 1, 1), nil), InvStateMachine)
}

func TestStateMachineSafety(t *testing.T) {
	a, b := chainOf(0, 1, 1), chainOf(7, 1, 1)
	var c checker
	wantClean(t, c.observeApply(1, a[0]))
	wantClean(t, c.observeApply(2, a[0]))
	wantClean(t, c.observeApply(1, a[1]))
	wantViolation(t, c.observeApply(3, b[1]), InvStateMachine)
	wantViolation(t, c.observeApply(3, chainOf(0, 1, 1, 1, 1)[3]), InvHostContract) // skipped index 3
}

func TestHashChainValidity(t *testing.T) {
	good := chainOf(0, 1, 1, 2)
	var c checker
	wantClean(t, c.observeAppend(0, [][]raft.Entry{good, nil}, 1))

	bad := chainOf(0, 1, 1, 2)
	bad[1].Data = []byte("tampered")
	wantViolation(t, c.observeAppend(0, [][]raft.Entry{bad, nil}, 1), InvHashChain)
	wantViolation(t, checkLogsFull([][]raft.Entry{bad, good}), InvHashChain)
}

func TestLogMatching(t *testing.T) {
	a := chainOf(0, 1, 1, 2)
	var c checker

	t.Run("identical prefixes with diverging suffix terms are fine", func(t *testing.T) {
		b := append(chainOf(0, 1, 1), raft.NewEntry(a[1].Hash, 3, 3, []byte("x")))
		wantClean(t, c.observeAppend(1, [][]raft.Entry{a, b}, 3))
		wantClean(t, checkLogsFull([][]raft.Entry{a, b}))
	})
	t.Run("same index and term but different entry", func(t *testing.T) {
		b := append(chainOf(0, 1, 1), raft.NewEntry(a[1].Hash, 2, 3, []byte("different")))
		wantViolation(t, c.observeAppend(1, [][]raft.Entry{a, b}, 3), InvLogMatching)
		wantViolation(t, checkLogsFull([][]raft.Entry{a, b}), InvLogMatching)
	})
	t.Run("same term at the tip but different earlier entries", func(t *testing.T) {
		// Both chains are internally valid and both end in (index 3, term 2),
		// yet they differ at index 1: Log Matching is broken.
		b := chainOf(7, 1, 1, 2)
		wantViolation(t, checkLogsFull([][]raft.Entry{a, b}), InvLogMatching)
	})
}

func TestLogTermsMustNotDecrease(t *testing.T) {
	var c checker
	log := chainOf(0, 2, 1) // valid chain, but term goes backwards
	wantViolation(t, c.observeAppend(0, [][]raft.Entry{log}, 1), InvLogTermMonotonic)
}
