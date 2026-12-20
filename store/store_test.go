package store

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/wal"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func opts(seg int64) Options { return Options{SegmentSize: seg, Logger: quiet(), NoSync: true} }

// chain builds n entries starting at index first, chained from prev.
func chain(prev raft.Hash, first uint64, n, size int) []raft.Entry {
	var out []raft.Entry
	for i := 0; i < n; i++ {
		data := bytes.Repeat([]byte{byte(first) + byte(i)}, size)
		e := raft.NewEntry(prev, 1+(first+uint64(i))/50, first+uint64(i), data)
		out = append(out, e)
		prev = e.Hash
	}
	return out
}

func appendAll(t *testing.T, s Store, ents []raft.Entry) {
	t.Helper()
	for _, e := range ents {
		if err := s.Append(e); err != nil {
			t.Fatalf("Append %d: %v", e.Index, err)
		}
	}
}

func same(a, b []raft.Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Index != b[i].Index || a[i].Term != b[i].Term || a[i].Hash != b[i].Hash || !bytes.Equal(a[i].Data, b[i].Data) {
			return false
		}
	}
	return true
}

// stores runs a test against the disk store and the in-memory one.
func stores(t *testing.T, f func(t *testing.T, open func() Store)) {
	t.Run("disk", func(t *testing.T) {
		dir := t.TempDir()
		var cur *Disk
		f(t, func() Store {
			if cur != nil {
				cur.Close()
			}
			d, err := Open(dir, opts(3000)) // a few dozen entries per segment
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			cur = d
			return d
		})
		if cur != nil {
			cur.Close()
		}
	})
	t.Run("mem", func(t *testing.T) {
		m := NewMem()
		f(t, func() Store { return m })
	})
}

func TestAppendAndRead(t *testing.T) {
	stores(t, func(t *testing.T, open func() Store) {
		s := open()
		if s.Len() != 0 || s.Head() != (raft.Hash{}) {
			t.Fatalf("a fresh store has %d entries", s.Len())
		}
		ents := chain(raft.Hash{}, 1, 700, 60)
		appendAll(t, s, ents)
		if s.Len() != 700 || s.Head() != ents[699].Hash {
			t.Fatalf("len %d head %s", s.Len(), s.Head())
		}
		for _, c := range []struct {
			from  uint64
			limit int
			want  []raft.Entry
		}{
			{1, 5, ents[0:5]},
			{0, 3, ents[0:3]},
			{255, 4, ents[254:258]},   // across an index stride
			{256, 1, ents[255:256]},   // on one
			{300, 400, ents[299:699]}, // across several segments
			{690, 100, ents[689:700]}, // stops at the end
			{700, 1, ents[699:700]},
		} {
			got, err := s.Read(c.from, c.limit)
			if err != nil || !same(got, c.want) {
				t.Errorf("Read(%d,%d): %d entries, err %v; want %d", c.from, c.limit, len(got), err, len(c.want))
			}
		}
		if got, _ := s.Read(701, 5); len(got) != 0 {
			t.Errorf("a read past the end returned %d entries", len(got))
		}

		// Reopening keeps everything and appending continues the chain.
		s = open()
		if s.Len() != 700 || s.Head() != ents[699].Hash {
			t.Fatalf("after reopening: len %d", s.Len())
		}
		more := chain(ents[699].Hash, 701, 30, 60)
		appendAll(t, s, more)
		got, err := s.Read(690, 50)
		if err != nil || !same(got, append(append([]raft.Entry(nil), ents[689:]...), more...)) {
			t.Fatalf("read across the reopen: %d entries, %v", len(got), err)
		}
		checked, bad, err := Verify(s, s.Len())
		if err != nil || bad != nil || checked != 730 {
			t.Fatalf("Verify = %d, %v, %v", checked, bad, err)
		}
	})
}

func TestAppendRefusesAnEntryThatDoesNotJoin(t *testing.T) {
	stores(t, func(t *testing.T, open func() Store) {
		s := open()
		ents := chain(raft.Hash{}, 1, 5, 10)
		appendAll(t, s, ents)
		other := chain(raft.Hash{9}, 6, 1, 10)[0]
		for name, e := range map[string]raft.Entry{
			"a chain that does not join":    other,
			"a repeated index":              ents[4],
			"a gap":                         chain(ents[4].Hash, 7, 1, 10)[0],
			"an entry with a forged hash":   func() raft.Entry { e := chain(ents[4].Hash, 6, 1, 10)[0]; e.Hash[0] ^= 1; return e }(),
			"an entry with altered payload": func() raft.Entry { e := chain(ents[4].Hash, 6, 1, 10)[0]; e.Data = []byte("x"); return e }(),
		} {
			if err := s.Append(e); err == nil {
				t.Errorf("%s was accepted", name)
			}
		}
		if s.Len() != 5 {
			t.Fatalf("len = %d after refused appends", s.Len())
		}
	})
}

func TestTornTailIsCut(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, opts(0))
	if err != nil {
		t.Fatal(err)
	}
	ents := chain(raft.Hash{}, 1, 20, 30)
	appendAll(t, d, ents)
	d.Close()

	p := filepath.Join(dir, segName(1))
	fi, _ := os.Stat(p)
	for _, cut := range []int64{1, 7, 40} {
		if err := os.Truncate(p, fi.Size()-cut); err != nil {
			t.Fatal(err)
		}
		d, err = Open(dir, opts(0))
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if d.Len() != 19 {
			t.Fatalf("cut %d: %d entries, want 19", cut, d.Len())
		}
		// The store carries on from the last good entry.
		appendAll(t, d, ents[19:])
		d.Close()
		fi, _ = os.Stat(p)
	}
}

func TestCorruptionAndTamperingAreRefused(t *testing.T) {
	build := func(t *testing.T) (string, []raft.Entry) {
		dir := t.TempDir()
		d, err := Open(dir, opts(2000))
		if err != nil {
			t.Fatal(err)
		}
		ents := chain(raft.Hash{}, 1, 100, 40)
		appendAll(t, d, ents)
		d.Close()
		return dir, ents
	}

	t.Run("a flipped byte in the middle", func(t *testing.T) {
		dir, _ := build(t)
		p := filepath.Join(dir, segName(1))
		b, _ := os.ReadFile(p)
		b[len(b)/2] ^= 0xff
		os.WriteFile(p, b, 0o644)
		_, err := Open(dir, opts(2000))
		var ce *CorruptionError
		if err == nil || !strings.Contains(err.Error(), "corrupt record") {
			t.Fatalf("err = %v (%T), want a corruption error", err, ce)
		}
	})

	t.Run("an edited payload with a fixed-up CRC is caught by the chain", func(t *testing.T) {
		dir, _ := build(t)
		p := filepath.Join(dir, segName(1))
		b, _ := os.ReadFile(p)
		// Third record: change a data byte and recompute the CRC.
		off := 0
		for i := 0; i < 2; i++ {
			_, _, size, _ := wal.ParseRecord(b[off:])
			off += size
		}
		_, payload, size, _ := wal.ParseRecord(b[off:])
		payload[len(payload)-1] ^= 1
		c := crc32.Update(0, crc32.MakeTable(crc32.Castagnoli), b[off:off+4])
		c = crc32.Update(c, crc32.MakeTable(crc32.Castagnoli), []byte{b[off+8]})
		c = crc32.Update(c, crc32.MakeTable(crc32.Castagnoli), b[off+wal.RecordHeaderSize:off+size])
		binary.LittleEndian.PutUint32(b[off+4:], c)
		os.WriteFile(p, b, 0o644)
		_, err := Open(dir, opts(2000))
		if err == nil || !strings.Contains(err.Error(), "broken at index 3") {
			t.Fatalf("err = %v, want a chain break at index 3", err)
		}
	})

	t.Run("a missing segment", func(t *testing.T) {
		dir, _ := build(t)
		des, _ := os.ReadDir(dir)
		var segs []string
		for _, de := range des {
			if strings.HasSuffix(de.Name(), ".seg") {
				segs = append(segs, de.Name())
			}
		}
		if len(segs) < 3 {
			t.Fatalf("only %d segments", len(segs))
		}
		os.Remove(filepath.Join(dir, segs[1]))
		if _, err := Open(dir, opts(2000)); err == nil || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("a second process", func(t *testing.T) {
		dir, _ := build(t)
		d, err := Open(dir, opts(2000))
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if _, err := Open(dir, opts(2000)); err == nil {
			t.Fatal("a second Open of a locked store succeeded")
		}
	})
}

func TestVerifyFindsTheFirstBadIndex(t *testing.T) {
	m := NewMem()
	ents := chain(raft.Hash{}, 1, 10, 5)
	appendAll(t, m, ents)
	m.ents[6].Data = []byte("edited")
	checked, bad, err := Verify(m, 10)
	if err != nil || bad == nil || bad.Index != 7 || checked != 6 {
		t.Fatalf("Verify = %d, %v, %v", checked, bad, err)
	}
}

func TestReadWhileAppending(t *testing.T) {
	d, err := Open(t.TempDir(), opts(4000))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ents := chain(raft.Hash{}, 1, 2000, 50)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, e := range ents {
			if err := d.Append(e); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := 0; i < 200; i++ {
		n := d.Len()
		if n == 0 {
			continue
		}
		got, err := d.Read(1+n/2, 50)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 || !same(got, ents[n/2:n/2+uint64(len(got))]) {
			t.Fatalf("read at %d returned %d entries that differ from what was appended", 1+n/2, len(got))
		}
	}
	wg.Wait()
}
