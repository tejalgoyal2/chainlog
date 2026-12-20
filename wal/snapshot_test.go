package wal

import (
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

func snapshotAt(ents []raft.Entry, index uint64, meta string) raft.Snapshot {
	e := ents[index-1]
	return raft.Snapshot{Index: index, Term: e.Term, Hash: e.Hash, Meta: []byte(meta)}
}

func TestSnapshotRecordCompactsTheReplayedLog(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(3))
	l, _ := mustOpen(t, dir, testOpts(0))
	ents := chain(nil, 1, 10, 24, rng)
	hs := &raft.HardState{Term: 1, VotedFor: 2}
	mustSave(t, l, hs, ents)
	snap := snapshotAt(ents, 6, "sessions")
	if err := l.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	more := chain(ents, 1, 3, 24, rng)
	mustSave(t, l, nil, more)
	l.Close()

	l, rs := mustOpen(t, dir, testOpts(0))
	defer l.Close()
	if rs.Snapshot.Index != 6 || rs.Snapshot.Term != 1 || rs.Snapshot.Hash != snap.Hash || string(rs.Snapshot.Meta) != "sessions" {
		t.Fatalf("snapshot = %+v", rs.Snapshot)
	}
	want := append(append([]raft.Entry(nil), ents[6:]...), more...)
	if !sameEntries(rs.Entries, want) || rs.Entries[0].Index != 7 {
		t.Fatalf("entries start at %d with %d entries, want 7 and %d", rs.Entries[0].Index, len(rs.Entries), len(want))
	}
	if rs.HardState != *hs {
		t.Fatalf("hard state = %+v", rs.HardState)
	}
	// The log continues where it left off.
	mustSave(t, l, nil, chain(append(ents, more...), 1, 1, 8, rng))
	if err := l.Save(nil, chain(ents[:3], 1, 1, 8, rng)); err == nil {
		t.Fatal("entries below the snapshot were accepted")
	}
}

func TestSnapshotDeletesWholeSegmentsOnly(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(4))
	l, _ := mustOpen(t, dir, testOpts(600)) // a few entries per segment
	hs := &raft.HardState{Term: 5, VotedFor: 3}
	mustSave(t, l, hs, nil)
	ents := chain(nil, 5, 40, 40, rng)
	for i := 0; i < len(ents); i += 5 {
		mustSave(t, l, nil, ents[i:i+5])
	}
	before := len(segments(t, dir))
	if before < 6 {
		t.Fatalf("only %d segments, the test needs several", before)
	}
	snap := snapshotAt(ents, 30, "m")
	if err := l.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	after := segments(t, dir)
	if len(after) >= before {
		t.Fatalf("no segment was deleted: %d before, %d after", before, len(after))
	}
	if l.Segments() != len(after) {
		t.Errorf("Segments() = %d, %d files", l.Segments(), len(after))
	}
	// Every entry above the snapshot is still in the files that remain.
	l.Close()
	l, rs := mustOpen(t, dir, testOpts(600))
	defer l.Close()
	if rs.Snapshot.Index != 30 || !sameEntries(rs.Entries, ents[30:]) {
		t.Fatalf("restored snapshot %d with %d entries, want 30 and %d", rs.Snapshot.Index, len(rs.Entries), len(ents)-30)
	}
	if rs.HardState != *hs {
		t.Fatalf("the hard state was lost with the deleted segments: %+v", rs.HardState)
	}
}

func TestSnapshotThatReplacesTheLog(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(5))
	l, _ := mustOpen(t, dir, testOpts(500))
	own := chain(nil, 1, 12, 30, rng)
	mustSave(t, l, &raft.HardState{Term: 1}, own)

	// The leader's log shares nothing with ours past index 3.
	leader := chain(own[:3], 2, 20, 30, rng)
	snap := snapshotAt(leader, 15, "from leader")
	if err := l.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	next := chain(leader[:15], 2, 2, 30, rng)
	mustSave(t, l, &raft.HardState{Term: 2}, next)
	l.Close()

	l, rs := mustOpen(t, dir, testOpts(500))
	defer l.Close()
	if rs.Snapshot.Index != 15 || string(rs.Snapshot.Meta) != "from leader" || !sameEntries(rs.Entries, next) {
		t.Fatalf("restored snapshot %d, %d entries", rs.Snapshot.Index, len(rs.Entries))
	}
	if rs.HardState.Term != 2 {
		t.Fatalf("hard state = %+v", rs.HardState)
	}
}

func TestSnapshotThenTruncateAndRewrite(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(6))
	l, _ := mustOpen(t, dir, testOpts(0))
	ents := chain(nil, 1, 10, 20, rng)
	mustSave(t, l, nil, ents)
	if err := l.SaveSnapshot(snapshotAt(ents, 4, "")); err != nil {
		t.Fatal(err)
	}
	// An uncommitted tail above the snapshot is replaced.
	repl := chain(ents[:7], 2, 3, 20, rng)
	mustSave(t, l, nil, repl)
	l.Close()
	l, rs := mustOpen(t, dir, testOpts(0))
	defer l.Close()
	want := append(append([]raft.Entry(nil), ents[4:7]...), repl...)
	if !sameEntries(rs.Entries, want) {
		t.Fatalf("entries = %d, want %d", len(rs.Entries), len(want))
	}
}

func TestSnapshotRefusesWhatItCannotTrust(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(7))
	l, _ := mustOpen(t, dir, testOpts(500))
	ents := chain(nil, 1, 30, 40, rng)
	for i := 0; i < len(ents); i += 5 {
		mustSave(t, l, nil, ents[i:i+5])
	}
	if err := l.SaveSnapshot(snapshotAt(ents, 25, "")); err != nil {
		t.Fatal(err)
	}
	if err := l.SaveSnapshot(snapshotAt(ents, 10, "")); err == nil {
		t.Fatal("a snapshot below the last one was accepted")
	}
	l.Close()

	t.Run("a missing middle segment", func(t *testing.T) {
		d := copyDir(t, dir)
		segs := segments(t, d)
		if len(segs) < 3 {
			t.Skip("need three segments")
		}
		if err := os.Remove(segs[1]); err != nil {
			t.Fatal(err)
		}
		if _, _, err := OpenOptions(d, testOpts(500)); err == nil || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("the segment holding the snapshot record is gone", func(t *testing.T) {
		d := copyDir(t, dir)
		segs := segments(t, d)
		if err := os.Remove(segs[len(segs)-1]); err != nil {
			t.Fatal(err)
		}
		// What is left starts above index 1 with no snapshot to explain it.
		if _, _, err := OpenOptions(d, testOpts(500)); err == nil {
			t.Fatal("a log that starts mid-way with no snapshot was accepted")
		}
	})
}
