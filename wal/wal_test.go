package wal

import (
	"bytes"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

func TestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(1))
	l, rs := mustOpen(t, dir, testOpts(0))
	if rs.HardState != (raft.HardState{}) || len(rs.Entries) != 0 {
		t.Fatalf("fresh dir restored %+v", rs)
	}

	var m model
	hs := &raft.HardState{Term: 3, VotedFor: 2}
	ents := chain(nil, 1, 5, 40, rng)
	ents = append(ents, raft.NewEntry(ents[4].Hash, 3, 6, nil)) // a no-op entry
	mustSave(t, l, hs, ents)
	m.save(hs, ents)
	hs2 := &raft.HardState{Term: 4}
	mustSave(t, l, hs2, nil)
	m.save(hs2, nil)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, rs = mustOpen(t, dir, testOpts(0))
	defer l.Close()
	if !sameState(rs, m) {
		t.Fatalf("restored %+v, want %+v", rs, m)
	}
	if !rs.Entries[5].IsNoop() {
		t.Fatal("no-op entry came back with data")
	}
}

func TestTruncateAndAppend(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(2))
	l, _ := mustOpen(t, dir, testOpts(0))
	var m model

	first := chain(nil, 1, 10, 16, rng)
	mustSave(t, l, nil, first)
	m.save(nil, first)

	// Replace everything from index 7 with a different suffix.
	repl := chain(m.ents[:6], 2, 2, 16, rng)
	mustSave(t, l, &raft.HardState{Term: 2}, repl)
	m.save(&raft.HardState{Term: 2}, repl)
	if len(m.ents) != 8 {
		t.Fatalf("model has %d entries", len(m.ents))
	}

	// Replace the whole log.
	all := chain(nil, 5, 3, 16, rng)
	mustSave(t, l, nil, all)
	m.save(nil, all)
	l.Close()

	l, rs := mustOpen(t, dir, testOpts(0))
	defer l.Close()
	if !sameState(rs, m) || len(rs.Entries) != 3 {
		t.Fatalf("restored %d entries, want the 3 that replaced the log", len(rs.Entries))
	}
}

func TestSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(3))
	const segSize = 600
	l, _ := mustOpen(t, dir, testOpts(segSize))
	var m model
	for i := 0; i < 12; i++ {
		ents := chain(m.ents, 1, 3, 50, rng)
		mustSave(t, l, nil, ents)
		m.save(nil, ents)
	}
	segs := segments(t, dir)
	if len(segs) < 5 {
		t.Fatalf("only %d segments for %d entries", len(segs), len(m.ents))
	}
	for _, p := range segs[:len(segs)-1] {
		if sz := fileSize(t, p); sz > segSize {
			t.Errorf("%s is %d bytes, over the %d limit", filepath.Base(p), sz, segSize)
		}
	}

	// Truncate back into the first segment, then across several again, and
	// check each state survives a reopen.
	for _, keep := range []int{2, 0} {
		ents := chain(m.ents[:keep], 2, 4, 50, rng)
		mustSave(t, l, nil, ents)
		m.save(nil, ents)
		l.Close()
		var rs raft.Restored
		l, rs = mustOpen(t, dir, testOpts(segSize))
		if !sameState(rs, m) {
			t.Fatalf("after truncating to %d: restored %d entries, want %d", keep, len(rs.Entries), len(m.ents))
		}
	}
	l.Close()
}

func TestSegmentMustNotBeMissing(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(4))
	l, _ := mustOpen(t, dir, testOpts(300))
	var m model
	for i := 0; i < 8; i++ {
		ents := chain(m.ents, 1, 2, 60, rng)
		mustSave(t, l, nil, ents)
		m.save(nil, ents)
	}
	l.Close()
	segs := segments(t, dir)
	if err := os.Remove(segs[1]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenOptions(dir, testOpts(300)); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("Open with a missing segment: %v", err)
	}
}

func TestSaveRejectsBadInput(t *testing.T) {
	l, _ := mustOpen(t, t.TempDir(), testOpts(0))
	defer l.Close()
	rng := rand.New(rand.NewSource(5))
	ents := chain(nil, 1, 3, 8, rng)
	if err := l.Save(nil, ents[1:]); err == nil {
		t.Error("a gap before the first entry was accepted")
	}
	if err := l.Save(nil, []raft.Entry{ents[0], ents[2]}); err == nil {
		t.Error("non-contiguous entries were accepted")
	}
	// Neither rejection may poison the log.
	mustSave(t, l, nil, ents)
}

func TestDirectoryIsLocked(t *testing.T) {
	dir := t.TempDir()
	l, _ := mustOpen(t, dir, testOpts(0))
	if _, _, err := OpenOptions(dir, testOpts(0)); err == nil {
		t.Fatal("second Open of the same directory succeeded")
	}
	l.Close()
	l, _ = mustOpen(t, dir, testOpts(0))
	l.Close()
}

// TestSaveWithFsync runs the real durability path once.
func TestSaveWithFsync(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(6))
	l, _, err := OpenOptions(dir, Options{SegmentSize: 400, Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	var m model
	for i := 0; i < 6; i++ {
		ents := chain(m.ents, 1, 2, 64, rng)
		hs := &raft.HardState{Term: uint64(i + 1)}
		mustSave(t, l, hs, ents)
		m.save(hs, ents)
	}
	l.Close()
	l, rs := mustOpen(t, dir, testOpts(400))
	defer l.Close()
	if !sameState(rs, m) {
		t.Fatal("state lost across reopen")
	}
}

// step is one record of a final Save and the model after it is applied.
type step struct {
	size  int // encoded size of the record
	after model
}

func TestCrashAtEveryByteOfFinalRecord(t *testing.T) {
	type final func(m model, rng *rand.Rand) (hs *raft.HardState, ents []raft.Entry, steps []step)
	entryRec := func(e raft.Entry) int { return headerSize + entryFixedSize + len(e.Data) }

	cases := []struct {
		name   string
		segSz  int64
		final  final
		newSeg bool // the final Save starts a new segment
	}{
		{"append one entry", 0, func(m model, rng *rand.Rand) (*raft.HardState, []raft.Entry, []step) {
			ents := chain(m.ents, 2, 1, 100, rng)
			after := m.clone()
			after.save(nil, ents)
			return nil, ents, []step{{entryRec(ents[0]), after}}
		}, false},
		{"hard state only", 0, func(m model, rng *rand.Rand) (*raft.HardState, []raft.Entry, []step) {
			hs := &raft.HardState{Term: 9, VotedFor: 3}
			after := m.clone()
			after.save(hs, nil)
			return hs, nil, []step{{headerSize + hardStateSize, after}}
		}, false},
		{"truncate then append", 0, func(m model, rng *rand.Rand) (*raft.HardState, []raft.Entry, []step) {
			ents := chain(m.ents[:3], 2, 1, 70, rng)
			cut := m.clone()
			cut.ents = cut.ents[:3]
			after := cut.clone()
			after.save(nil, ents)
			return nil, ents, []step{{headerSize + truncateSize, cut}, {entryRec(ents[0]), after}}
		}, false},
		{"first record of a new segment", 600, func(m model, rng *rand.Rand) (*raft.HardState, []raft.Entry, []step) {
			// Grow the entry until it no longer fits the current segment.
			ents := chain(m.ents, 2, 1, 590, rng)
			after := m.clone()
			after.save(nil, ents)
			return nil, ents, []step{{entryRec(ents[0]), after}}
		}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rng := rand.New(rand.NewSource(7))
			l, _ := mustOpen(t, dir, testOpts(tc.segSz))
			var m model
			for i := 0; i < 4; i++ {
				ents := chain(m.ents, 1, 2, 60, rng)
				hs := &raft.HardState{Term: 1, VotedFor: 1}
				mustSave(t, l, hs, ents)
				m.save(hs, ents)
			}
			before := segments(t, dir)
			start := int(fileSize(t, before[len(before)-1]))
			hs, ents, steps := tc.final(m, rng)
			mustSave(t, l, hs, ents)
			l.Close()

			segs := segments(t, dir)
			last := segs[len(segs)-1]
			if tc.newSeg {
				if len(segs) != len(before)+1 {
					t.Fatalf("final Save did not rotate: %d -> %d segments", len(before), len(segs))
				}
				start = 0
			}
			full, err := os.ReadFile(last)
			if err != nil {
				t.Fatal(err)
			}
			total := 0
			for _, s := range steps {
				total += s.size
			}
			if len(full) != start+total {
				t.Fatalf("final Save wrote %d bytes, want %d", len(full)-start, total)
			}

			for cut := 0; cut <= total; cut++ {
				// Expected: the model after the last record that fits whole.
				want, done := m, 0
				for _, s := range steps {
					if done+s.size <= cut {
						done += s.size
						want = s.after
					}
				}
				d := copyDir(t, dir)
				if err := os.Truncate(filepath.Join(d, filepath.Base(last)), int64(start+cut)); err != nil {
					t.Fatal(err)
				}
				l2, rs, err := OpenOptions(d, testOpts(tc.segSz))
				if err != nil {
					t.Fatalf("cut at +%d of %d: Open failed: %v", cut, total, err)
				}
				if !sameState(rs, want) {
					t.Fatalf("cut at +%d of %d: restored %d entries, hs %+v; want %d entries, hs %+v",
						cut, total, len(rs.Entries), rs.HardState, len(want.ents), want.hs)
				}
				// The repaired log must accept writes and survive another reopen.
				more := chain(want.ents, 5, 1, 10, rng)
				mustSave(t, l2, nil, more)
				want = want.clone()
				want.save(nil, more)
				l2.Close()
				l3, rs3 := mustOpen(t, d, testOpts(tc.segSz))
				if !sameState(rs3, want) {
					t.Fatalf("cut at +%d: write after repair did not survive a reopen", cut)
				}
				l3.Close()
			}
		})
	}
}

// buildLog writes 10 entries in batches of 2 and returns the model.
func buildLog(t *testing.T, dir string, segSize int64, seed int64) model {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	l, _ := mustOpen(t, dir, testOpts(segSize))
	defer l.Close()
	var m model
	for i := 0; i < 5; i++ {
		ents := chain(m.ents, 1, 2, 30, rng)
		mustSave(t, l, nil, ents)
		m.save(nil, ents)
	}
	return m
}

func flipBit(t *testing.T, path string, off, bit int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[off] ^= 1 << bit
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// isPrefix reports whether got is a leading part of want.
func isPrefix(got, want []raft.Entry) bool {
	return len(got) <= len(want) && sameEntries(got, want[:len(got)])
}

func TestBitFlipInTheMiddleIsAHardError(t *testing.T) {
	src := t.TempDir()
	m := buildLog(t, src, 0, 8)
	seg := segments(t, src)[0]
	offs := recordOffsets(t, seg)
	mid := offs[4] // the fifth of ten records
	midEnd := offs[5]

	for off := mid; off < midEnd; off++ {
		for bit := 0; bit < 8; bit++ {
			d := copyDir(t, src)
			flipBit(t, filepath.Join(d, filepath.Base(seg)), off, bit)
			l, rs, err := OpenOptions(d, testOpts(0))
			if err == nil {
				l.Close()
				// Only a flip that makes the length run past the end of the
				// file may pass, and then only as a clean prefix.
				if off >= mid+4 {
					t.Fatalf("flip at %d bit %d: Open succeeded", off, bit)
				}
				if !isPrefix(rs.Entries, m.ents) {
					t.Fatalf("flip at %d bit %d: restored something that was never written", off, bit)
				}
				continue
			}
			var ce *CorruptionError
			if !errors.As(err, &ce) {
				t.Fatalf("flip at %d bit %d: want a CorruptionError, got %v", off, bit, err)
			}
			if ce.Offset != int64(mid) || ce.Segment != filepath.Base(seg) {
				t.Fatalf("flip at %d bit %d: error names %s offset %d, want %s offset %d",
					off, bit, ce.Segment, ce.Offset, filepath.Base(seg), mid)
			}
			if !strings.Contains(err.Error(), ce.Segment) {
				t.Fatalf("error text %q does not name the segment", err)
			}
		}
	}
}

func TestBitFlipInAnEarlierSegmentIsAHardError(t *testing.T) {
	src := t.TempDir()
	buildLog(t, src, 250, 9)
	segs := segments(t, src)
	if len(segs) < 3 {
		t.Fatalf("want several segments, got %d", len(segs))
	}
	first := segs[0]
	offs := recordOffsets(t, first)
	lastRec := offs[len(offs)-1]
	size := int(fileSize(t, first))
	// Every bit of the final record of a closed segment: even there a bad
	// record is corruption, because a closed segment was fsynced whole.
	for off := lastRec; off < size; off++ {
		for bit := 0; bit < 8; bit++ {
			d := copyDir(t, src)
			flipBit(t, filepath.Join(d, filepath.Base(first)), off, bit)
			if l, _, err := OpenOptions(d, testOpts(250)); err == nil {
				l.Close()
				t.Fatalf("flip at %d bit %d of a closed segment: Open succeeded", off, bit)
			}
		}
	}
}

func TestBitFlipAtTheTailIsCutOff(t *testing.T) {
	src := t.TempDir()
	m := buildLog(t, src, 0, 10)
	seg := segments(t, src)[0]
	offs := recordOffsets(t, seg)
	lastRec := offs[len(offs)-1]
	size := int(fileSize(t, seg))
	want := m.ents[:len(m.ents)-1]

	for off := lastRec; off < size; off++ {
		for bit := 0; bit < 8; bit++ {
			d := copyDir(t, src)
			path := filepath.Join(d, filepath.Base(seg))
			flipBit(t, path, off, bit)
			l, rs, err := OpenOptions(d, testOpts(0))
			if err != nil {
				// A flip in the length field can shorten the record so that
				// it ends before the file does. A torn write cannot do that,
				// so it is reported as corruption.
				var ce *CorruptionError
				if off >= lastRec+4 || !errors.As(err, &ce) || ce.Offset != int64(lastRec) {
					t.Fatalf("flip at %d bit %d: %v", off, bit, err)
				}
				continue
			}
			l.Close()
			if !sameEntries(rs.Entries, want) {
				t.Fatalf("flip at %d bit %d: restored %d entries, want %d", off, bit, len(rs.Entries), len(want))
			}
			if got := fileSize(t, path); got != int64(lastRec) {
				t.Fatalf("flip at %d bit %d: file is %d bytes after repair, want %d", off, bit, got, lastRec)
			}
		}
	}
}

func TestTornTailIsLogged(t *testing.T) {
	src := t.TempDir()
	buildLog(t, src, 0, 11)
	seg := segments(t, src)[0]
	if err := os.Truncate(seg, fileSize(t, seg)-3); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	opts := testOpts(0)
	opts.Logger = newBufLogger(&out)
	l, _ := mustOpen(t, src, opts)
	l.Close()
	if !strings.Contains(out.String(), "torn record") || !strings.Contains(out.String(), filepath.Base(seg)) {
		t.Fatalf("recovery log %q does not report the cut", out.String())
	}
}

// rewriteEntry changes the entry at index in a single-segment log and fixes
// the record's CRC, as an attacker with write access to the file would.
func rewriteEntry(t *testing.T, dir string, index uint64, edit func(*raft.Entry)) {
	t.Helper()
	path := segments(t, dir)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	for off := 0; off < len(data); {
		typ, payload, size, err := parseRecord(data[off:])
		if err != nil {
			t.Fatal(err)
		}
		if typ == recEntry {
			e, _ := decodeEntry(payload)
			if e.Index == index {
				edit(&e)
				payload = entryPayload(e)
			}
		}
		out = appendRecord(out, typ, payload)
		off += size
	}
	if err := os.WriteFile(path, out, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestTamperedPayloadWithValidCRCFailsTheHashChain(t *testing.T) {
	t.Run("payload edited", func(t *testing.T) {
		dir := t.TempDir()
		buildLog(t, dir, 0, 12)
		rewriteEntry(t, dir, 4, func(e *raft.Entry) { e.Data[0] ^= 0xff })
		_, _, err := OpenOptions(dir, testOpts(0))
		var te *raft.TamperError
		if !errors.As(err, &te) || te.Index != 4 {
			t.Fatalf("Open = %v, want a TamperError at index 4", err)
		}
		if !strings.Contains(err.Error(), "index 4") {
			t.Fatalf("error %q does not name the index", err)
		}
	})
	t.Run("payload and hash edited", func(t *testing.T) {
		dir := t.TempDir()
		buildLog(t, dir, 0, 13)
		rewriteEntry(t, dir, 4, func(e *raft.Entry) {
			e.Data[0] ^= 0xff
			e.Hash = raft.ComputeHash(e.PrevHash, e.Term, e.Index, e.Data)
		})
		_, _, err := OpenOptions(dir, testOpts(0))
		var te *raft.TamperError
		if !errors.As(err, &te) || te.Index != 5 {
			t.Fatalf("Open = %v, want a TamperError at index 5, where the chain breaks", err)
		}
	})
}

func TestFailedOpenLeavesFilesAlone(t *testing.T) {
	dir := t.TempDir()
	buildLog(t, dir, 0, 14)
	seg := segments(t, dir)[0]
	rewriteEntry(t, dir, 2, func(e *raft.Entry) { e.Data[0] ^= 1 })
	f, err := os.OpenFile(seg, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{1, 2, 3}) // a torn tail on top of the tampering
	f.Close()
	before, _ := os.ReadFile(seg)
	if _, _, err := OpenOptions(dir, testOpts(0)); err == nil {
		t.Fatal("tampered log opened")
	}
	after, _ := os.ReadFile(seg)
	if !bytes.Equal(before, after) {
		t.Fatal("a failed Open modified the segment")
	}
}
