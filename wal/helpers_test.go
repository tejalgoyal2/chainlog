package wal

import (
	"bytes"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

// model is the in-memory reference for what a Log should hold.
type model struct {
	hs   raft.HardState
	ents []raft.Entry
}

func (m *model) save(hs *raft.HardState, ents []raft.Entry) {
	if hs != nil {
		m.hs = *hs
	}
	if len(ents) > 0 {
		m.ents = append(m.ents[:ents[0].Index-1:ents[0].Index-1], ents...)
	}
}

func (m model) clone() model {
	return model{hs: m.hs, ents: append([]raft.Entry(nil), m.ents...)}
}

// chain builds n entries that continue ents at index len(ents)+1, so a test
// can append at the tail or, by passing a shorter prefix, replace a suffix.
func chain(ents []raft.Entry, term uint64, n, size int, rng *rand.Rand) []raft.Entry {
	var prev raft.Hash
	if len(ents) > 0 {
		prev = ents[len(ents)-1].Hash
	}
	out := make([]raft.Entry, 0, n)
	for i := 0; i < n; i++ {
		var data []byte
		if size > 0 {
			data = make([]byte, size)
			rng.Read(data)
		}
		e := raft.NewEntry(prev, term, uint64(len(ents)+i+1), data)
		out = append(out, e)
		prev = e.Hash
	}
	return out
}

func sameEntries(a, b []raft.Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.Index != y.Index || x.Term != y.Term || x.PrevHash != y.PrevHash || x.Hash != y.Hash || !bytes.Equal(x.Data, y.Data) {
			return false
		}
	}
	return true
}

func sameState(rs raft.Restored, m model) bool {
	return rs.HardState == m.hs && sameEntries(rs.Entries, m.ents)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// testOpts skips fsync, which a test of the format and the recovery rules does
// not need; TestSaveWithFsync and the benchmarks cover the real path.
func testOpts(segSize int64) Options {
	return Options{SegmentSize: segSize, Logger: quiet(), noSync: true}
}

func mustOpen(t testing.TB, dir string, opts Options) (*Log, raft.Restored) {
	t.Helper()
	l, rs, err := OpenOptions(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return l, rs
}

func mustSave(t testing.TB, l *Log, hs *raft.HardState, ents []raft.Entry) {
	t.Helper()
	if err := l.Save(hs, ents); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

// segments returns the segment file paths in dir, in order.
func segments(t testing.TB, dir string) []string {
	t.Helper()
	seqs, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, s := range seqs {
		out = append(out, filepath.Join(dir, segmentName(s)))
	}
	return out
}

func fileSize(t testing.TB, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// copyDir copies the segment files of src into a fresh directory.
func copyDir(t testing.TB, src string) string {
	t.Helper()
	dst := t.TempDir()
	for _, p := range segments(t, src) {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, filepath.Base(p)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

// recordOffsets returns the start offset of every record in a segment file.
func recordOffsets(t testing.TB, path string) []int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var offs []int
	for off := 0; off < len(data); {
		_, _, size, err := parseRecord(data[off:])
		if err != nil {
			t.Fatalf("parse %s at %d: %v", path, off, err)
		}
		offs = append(offs, off)
		off += size
	}
	return offs
}

func newBufLogger(w io.Writer) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }
