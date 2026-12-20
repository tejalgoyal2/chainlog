package node

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/store"
)

// allEntries reads a node's whole applied log through Entries.
func allEntries(t *testing.T, n *Node) []raft.Entry {
	t.Helper()
	ctx, cancel := ctxTimeout()
	defer cancel()
	var out []raft.Entry
	for {
		es, err := n.Entries(ctx, uint64(len(out))+1, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(es) == 0 {
			return out
		}
		out = append(out, es...)
	}
}

func appendN(t *testing.T, n *Node, prefix string, count int) raft.Entry {
	t.Helper()
	ctx, cancel := ctxTimeout()
	defer cancel()
	var last raft.Entry
	for i := 0; i < count; i++ {
		e, err := n.Append(ctx, []byte(fmt.Sprintf("%s-%d", prefix, i)))
		if err != nil {
			t.Fatal(err)
		}
		last = e
	}
	return last
}

func TestCompactionKeepsEveryEntry(t *testing.T) {
	c := newClusterWith(t, 3, 10)
	lead := c.leader()
	last := appendN(t, c.nodes[lead].n, "e", 60)
	waitFor(t, "every node applied everything", func() bool {
		for _, id := range c.ids {
			st, err := c.nodes[id].n.Status(context.Background())
			if err != nil || st.Length < last.Index {
				return false
			}
		}
		return true
	})
	ref := allEntries(t, c.nodes[lead].n)
	if uint64(len(ref)) < last.Index || raft.Verify(ref) != nil {
		t.Fatalf("leader serves %d entries, verify %v", len(ref), raft.Verify(ref))
	}
	for _, id := range c.ids {
		n := c.nodes[id].n
		ctx, cancel := ctxTimeout()
		st, err := n.Status(ctx)
		cancel()
		if err != nil || st.Snapshots == 0 || st.SnapshotIndex == 0 {
			t.Fatalf("node %d: snapshots %d, raft log starts after %d (%v)", id, st.Snapshots, st.SnapshotIndex, err)
		}
		if got := allEntries(t, n); !reflect.DeepEqual(got[:len(ref)], ref) {
			t.Fatalf("node %d serves a different log", id)
		}
		restored := c.nodes[id].store.Restored()
		if restored.Snapshot.Index == 0 || uint64(len(restored.Entries)) >= last.Index {
			t.Fatalf("node %d: storage holds a snapshot at %d and %d entries; compaction left the log whole", id, restored.Snapshot.Index, len(restored.Entries))
		}
		if v, err := n.Verify(context.Background()); err != nil || v.Tampered != nil || v.Checked < last.Index {
			t.Fatalf("node %d verify: %+v %v", id, v, err)
		}
	}
}

func TestLaggingFollowerInstallsASnapshot(t *testing.T) {
	c := newClusterWith(t, 3, 10)
	lead := c.leader()
	var victim raft.ID
	for _, id := range c.ids {
		if id != lead {
			victim = id
		}
	}
	appendN(t, c.nodes[lead].n, "before", 5)
	c.net.block(victim, true)
	last := appendN(t, c.nodes[lead].n, "while-away", 100)

	c.net.block(victim, false)
	waitFor(t, "the follower catches up", func() bool {
		st, err := c.nodes[victim].n.Status(context.Background())
		return err == nil && st.Length >= last.Index
	})
	st, _ := c.nodes[victim].n.Status(context.Background())
	if st.Installed == 0 {
		t.Fatalf("the follower caught up without a snapshot: %+v", st)
	}
	ref, got := allEntries(t, c.nodes[lead].n), allEntries(t, c.nodes[victim].n)
	if len(got) < int(last.Index) || !reflect.DeepEqual(got[:last.Index], ref[:last.Index]) {
		t.Fatal("the follower's log differs from the leader's")
	}
	if v, err := c.nodes[victim].n.Verify(context.Background()); err != nil || v.Tampered != nil {
		t.Fatalf("verify: %+v %v", v, err)
	}
	// It takes part again: a write after the install reaches it.
	next := appendN(t, c.nodes[lead].n, "after", 3)
	waitFor(t, "a write after the install", func() bool {
		st, err := c.nodes[victim].n.Status(context.Background())
		return err == nil && st.Length >= next.Index
	})
}

func TestRestartAfterCompactionResumesFromTheStore(t *testing.T) {
	c := newClusterWith(t, 3, 10)
	lead := c.leader()
	var victim raft.ID
	for _, id := range c.ids {
		if id != lead {
			victim = id
		}
	}
	// A session whose request lands before the restart: the restarted node
	// must still know the client's latest sequence number.
	ctx, cancel := ctxTimeout()
	defer cancel()
	first, err := c.nodes[lead].n.AppendOnce(ctx, 77, 1, []byte("once"))
	if err != nil {
		t.Fatal(err)
	}
	last := appendN(t, c.nodes[lead].n, "x", 50)
	waitFor(t, "victim applied", func() bool {
		st, err := c.nodes[victim].n.Status(ctx)
		return err == nil && st.Length >= last.Index && st.Snapshots > 0
	})
	storage := c.nodes[victim].store
	c.stop(victim)
	if storage.Restored().Snapshot.Index == 0 {
		t.Fatal("no snapshot was recorded before the restart")
	}
	c.start(victim, storage)
	waitFor(t, "restarted node is back at the leader's length", func() bool {
		st, err := c.nodes[victim].n.Status(ctx)
		return err == nil && st.Length >= last.Index
	})
	ref, got := allEntries(t, c.nodes[lead].n), allEntries(t, c.nodes[victim].n)
	if !reflect.DeepEqual(got[:last.Index], ref[:last.Index]) {
		t.Fatal("the restarted node serves a different log")
	}
	// Make the restarted node the leader's retry target: its session table was
	// rebuilt, so a repeat of the old request is answered, not appended.
	c.stop(lead)
	nl := c.leader()
	res, err := c.nodes[nl].n.AppendOnce(ctx, 77, 1, []byte("once"))
	if err != nil || !res.Duplicate || res.Entry.Index != first.Entry.Index {
		t.Fatalf("a retry after the restarts: %+v, %v", res, err)
	}
}

func TestRecoverState(t *testing.T) {
	// A log of 12 entries, all applied into a store.
	var ents []raft.Entry
	prev := raft.Hash{}
	st := store.NewMem()
	for i := uint64(1); i <= 12; i++ {
		e := raft.NewEntry(prev, 1+i/6, i, []byte{byte(i)})
		ents = append(ents, e)
		prev = e.Hash
		if err := st.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	snapAt := func(i int) raft.Snapshot {
		e := ents[i-1]
		return raft.Snapshot{Index: e.Index, Term: e.Term, Hash: e.Hash}
	}
	newSM := func(s store.Store) *auditLog {
		sm := &auditLog{st: s}
		if err := sm.rebuild(); err != nil {
			t.Fatal(err)
		}
		return sm
	}

	t.Run("the log reaches the store", func(t *testing.T) {
		rs, rewrite, err := recoverState(raft.Restored{Snapshot: snapAt(5), Entries: ents[5:]}, newSM(st))
		if err != nil || rewrite != nil || rs.Applied != 12 || len(rs.Entries) != 7 {
			t.Fatalf("applied %d, %d entries, rewrite %v, err %v", rs.Applied, len(rs.Entries), rewrite, err)
		}
	})
	t.Run("the log reaches only part of the store", func(t *testing.T) {
		rs, rewrite, err := recoverState(raft.Restored{Snapshot: snapAt(5), Entries: ents[5:9]}, newSM(st))
		if err != nil || rewrite == nil || rewrite.Index != 12 || rs.Snapshot.Index != 12 || len(rs.Entries) != 0 || rs.Applied != 12 {
			t.Fatalf("%+v %v %v", rs, rewrite, err)
		}
	})
	t.Run("the log holds other entries at the store's last index", func(t *testing.T) {
		other := append([]raft.Entry(nil), ents[:8]...)
		prev := other[7].Hash
		for i := uint64(9); i <= 12; i++ {
			e := raft.NewEntry(prev, 9, i, []byte("other"))
			other = append(other, e)
			prev = e.Hash
		}
		_, rewrite, err := recoverState(raft.Restored{Snapshot: snapAt(5), Entries: other[5:]}, newSM(st))
		if err != nil || rewrite == nil || rewrite.Index != 12 || rewrite.Hash != ents[11].Hash {
			t.Fatalf("rewrite %+v err %v", rewrite, err)
		}
	})
	t.Run("a store that ends before the snapshot", func(t *testing.T) {
		short := store.NewMem()
		for _, e := range ents[:3] {
			short.Append(e)
		}
		if _, _, err := recoverState(raft.Restored{Snapshot: snapAt(5), Entries: ents[5:]}, newSM(short)); err == nil {
			t.Fatal("a store shorter than the snapshot was accepted")
		}
	})
	t.Run("a snapshot that is not the stored entry", func(t *testing.T) {
		bad := snapAt(5)
		bad.Hash[0] ^= 1
		if _, _, err := recoverState(raft.Restored{Snapshot: bad, Entries: ents[5:]}, newSM(st)); err == nil {
			t.Fatal("a snapshot that disagrees with the store was accepted")
		}
	})
	t.Run("an empty store and an uncompacted log", func(t *testing.T) {
		rs, rewrite, err := recoverState(raft.Restored{Entries: ents}, newSM(store.NewMem()))
		if err != nil || rewrite != nil || rs.Applied != 0 || len(rs.Entries) != 12 {
			t.Fatalf("%+v %v %v", rs, rewrite, err)
		}
	})
}
