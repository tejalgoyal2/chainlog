package node

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

// chainOf builds a valid hash chain of client entries, one per (client, seq).
func chainOf(reqs ...[2]uint64) []raft.Entry {
	var out []raft.Entry
	var prev raft.Hash
	for i, r := range reqs {
		e := raft.NewEntry(prev, 1, uint64(i+1), encodePayload(r[0], r[1], []byte("x")))
		out = append(out, e)
		prev = e.Hash
	}
	return out
}

func TestAuditLogClassifiesRepeats(t *testing.T) {
	// client 7: seq 1, seq 1 again, seq 2, seq 1 again (stale), seq 2 again.
	// client 8 reuses the same numbers and is independent. Client 0 has no
	// session, so its repeats are not repeats.
	ents := chainOf(
		[2]uint64{7, 1}, [2]uint64{7, 1}, [2]uint64{7, 2}, [2]uint64{7, 1}, [2]uint64{7, 2},
		[2]uint64{8, 1}, [2]uint64{0, 5}, [2]uint64{0, 5},
	)
	want := []outcome{fresh, duplicate, fresh, stale, duplicate, fresh, fresh, fresh}
	a := auditLog{st: store.NewMem()}
	for i, e := range ents {
		o, orig, err := a.apply(e)
		if err != nil {
			t.Fatal(err)
		}
		if o != want[i] {
			t.Fatalf("entry %d: outcome %d, want %d", e.Index, o, want[i])
		}
		if o == duplicate {
			// The answer to a duplicate is the first appearance.
			first := map[uint64]uint64{2: 1, 5: 3}[e.Index]
			if orig.Index != first || orig.Hash != ents[first-1].Hash {
				t.Fatalf("entry %d duplicates %+v, want entry %d", e.Index, orig, first)
			}
		}
	}
	if a.dups != 3 {
		t.Fatalf("dups = %d, want 3", a.dups)
	}
	if _, bad, err := store.Verify(a.st, a.length()); a.length() != uint64(len(ents)) || bad != nil || err != nil {
		t.Fatal("duplicates must stay in the log and keep the chain valid")
	}

	// Another replica applying the same log reaches the same state, and so does
	// a restarted node that rebuilds its table from the store.
	b := auditLog{st: store.NewMem()}
	for _, e := range ents {
		if _, _, err := b.apply(e); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(a.sessions, b.sessions) || a.dups != b.dups {
		t.Fatal("replay produced a different session table")
	}
	c := auditLog{st: a.st}
	if err := c.rebuild(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.sessions, c.sessions) || a.dups != c.dups {
		t.Fatal("rebuilding from the store produced a different session table")
	}
	if !a.sessionsMatch(b.encodeSessions()) {
		t.Fatal("two nodes with the same table encode it differently")
	}
}

// A retry after the original committed is answered from the session table: the
// same entry comes back and the log does not grow.
func TestAppendOnceRetryAfterCommit(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	n := c.nodes[lead].n
	ctx, cancel := ctxTimeout()
	defer cancel()

	first, err := n.AppendOnce(ctx, 9, 1, []byte("pay"))
	if err != nil || first.Duplicate {
		t.Fatalf("first = %+v, %v", first, err)
	}
	before, _ := n.Status(ctx)
	again, err := n.AppendOnce(ctx, 9, 1, []byte("pay"))
	if err != nil {
		t.Fatal(err)
	}
	if !again.Duplicate || again.Entry.Index != first.Entry.Index || again.Entry.Hash != first.Entry.Hash {
		t.Fatalf("retry = %+v, want the original %+v", again, first)
	}
	after, _ := n.Status(ctx)
	if after.Length != before.Length || after.LastIndex != before.LastIndex {
		t.Fatalf("retry grew the log: %d -> %d", before.LastIndex, after.LastIndex)
	}

	next, err := n.AppendOnce(ctx, 9, 2, []byte("pay again"))
	if err != nil || next.Duplicate || next.Entry.Index != first.Entry.Index+1 {
		t.Fatalf("next = %+v, %v", next, err)
	}
	if _, err := n.AppendOnce(ctx, 9, 1, []byte("pay")); !errors.Is(err, ErrStaleSeq) {
		t.Fatalf("old seq: %v, want ErrStaleSeq", err)
	}
}

// gateStorage blocks the first Save until released, so requests can pile up
// behind it.
type gateStorage struct {
	MemStorage
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (g *gateStorage) Save(hs *raft.HardState, ents []raft.Entry) error {
	for _, e := range ents {
		if _, _, data, ok := decodePayload(e.Data); ok && string(data) == "gate" {
			g.once.Do(func() { close(g.entered); <-g.release })
		}
	}
	return g.MemStorage.Save(hs, ents)
}

// A retry that races its original reaches the log twice. The second is marked
// when it is applied, the client gets the first entry's index for both, and the
// node counts one duplicate.
func TestAppendOnceRacingRetryIsMarked(t *testing.T) {
	store := &gateStorage{entered: make(chan struct{}), release: make(chan struct{})}
	n, err := New(Config{
		ID: 1, Peers: []raft.ID{1},
		TickInterval: time.Millisecond, ElectionTicks: 5, HeartbeatTicks: 1,
		Storage: store, Transport: funcTransport(func(raft.Message) {}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	defer func() { cancel(); <-done }()
	waitFor(t, "leader", func() bool {
		st, err := n.Status(ctx)
		return err == nil && st.State == raft.Leader
	})

	// Hold the loop inside a disk write, queue the request and its retry behind
	// it, then let them all through: both are proposed before either is applied.
	go n.AppendOnce(ctx, 1, 1, []byte("gate"))
	<-store.entered
	results := make(chan AppendResult, 2)
	for i := 0; i < 2; i++ {
		go func() {
			r, err := n.AppendOnce(ctx, 5, 1, []byte("charge"))
			if err != nil {
				t.Error(err)
			}
			results <- r
		}()
	}
	waitFor(t, "both requests queued", func() bool { return len(n.proposals) == 2 })
	close(store.release)

	a, b := <-results, <-results
	if a.Entry.Index != b.Entry.Index || a.Entry.Hash != b.Entry.Hash {
		t.Fatalf("the two answers name different entries: %+v and %+v", a.Entry, b.Entry)
	}
	if a.Duplicate == b.Duplicate {
		t.Fatalf("exactly one answer should be marked duplicate, got %v and %v", a.Duplicate, b.Duplicate)
	}
	st, err := n.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// no-op, gate, charge, charge again.
	if st.Duplicates != 1 || st.Length != 4 {
		t.Fatalf("duplicates %d, length %d; want 1 and 4: the repeat stays in the log, marked", st.Duplicates, st.Length)
	}
	if v, err := n.Verify(ctx); err != nil || v.Tampered != nil {
		t.Fatalf("verify: %+v, %v", v, err)
	}
}
