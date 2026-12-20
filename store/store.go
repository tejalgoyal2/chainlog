// Package store is the audit store: the applied entries of the log, kept
// forever, in order, in append-only segment files.
//
// The Raft log and the WAL exist to replicate and to recover; once an entry is
// applied it has a second home here, and compaction (see Node.Compact) lets the
// Raft log and the WAL forget it. The audit log's purpose is to keep every
// entry, so nothing in this package deletes one.
//
// # Format
//
// A directory of segment files named by the index of their first entry,
// 0000000000000001.seg and so on, plus a LOCK file. A segment is a sequence of
// records framed as in the WAL ([length][crc32c][type][payload], package wal),
// every one an entry record with the WAL's entry payload. Segments rotate when
// they would pass 64 MB.
//
// # Opening
//
// Open reads every segment, checks every CRC and verifies the hash chain from
// the first entry to the last, and fails with the first bad index if it does
// not verify. A torn record at the end of the last segment (a crash during a
// write) is cut off, as in the WAL. Anything else that does not parse is
// corruption and Open fails. While it reads, Open records the file offset of
// every 256th entry, so Read can start close to any index without a scan.
//
// # Durability
//
// Append buffers; Flush hands the buffer to the operating system, which is
// enough to survive the process being killed; Sync also forces it to stable
// storage. A node syncs the store before it records a snapshot in the WAL, so
// whatever the WAL has dropped is durable here, and not otherwise: between
// snapshots the WAL still holds every entry the store might lose.
package store

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/wal"
)

// DefaultSegmentSize is the size at which Append starts a new segment.
const DefaultSegmentSize = 64 << 20

const (
	recEntry = 1
	// indexStride is how many entries lie between two remembered offsets.
	indexStride = 256
	// flushAt is how much Append buffers before it writes.
	flushAt = 1 << 20
)

// Store is a hash-chained, append-only sequence of entries starting at index 1.
// It is safe for concurrent use: the node appends on its own goroutine while
// readers serve the Entries and Verify calls.
type Store interface {
	// Append adds the next entry, which must carry index Len()+1 and chain
	// from Head().
	Append(e raft.Entry) error
	// Flush writes buffered entries to the operating system.
	Flush() error
	// Sync flushes and then forces the entries to stable storage.
	Sync() error
	// Len is the number of entries, which is also the last index.
	Len() uint64
	// Head is the hash of the last entry, or the zero hash when empty.
	Head() raft.Hash
	// Read returns up to limit entries starting at index from (1-based), fewer
	// at the end, none past it.
	Read(from uint64, limit int) ([]raft.Entry, error)
	Close() error
}

// CorruptionError reports a record that cannot be trusted and is not a torn
// write at the end of the last segment.
type CorruptionError struct {
	Segment string
	Offset  int64
	Reason  string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("store: corrupt record in %s at offset %d: %s", e.Segment, e.Offset, e.Reason)
}

// Options configures Open. The zero value means the defaults.
type Options struct {
	SegmentSize int64
	Logger      *slog.Logger // nil means slog.Default()
	NoSync      bool         // tests only: skip fsync
}

type segment struct {
	first uint64
	path  string
	count uint64
	offs  []int64 // offs[k] is the file offset of entry first+k*indexStride
}

// Disk is a Store in a directory.
type Disk struct {
	mu   sync.Mutex
	dir  string
	opts Options
	lock *os.File

	segs   []*segment
	f      *os.File // the last segment, open for append
	size   int64    // bytes in it, flushed or buffered
	buf    []byte
	length uint64
	head   raft.Hash
	err    error
}

func segName(first uint64) string { return fmt.Sprintf("%016d.seg", first) }

// Open opens the store in dir, creating it if needed, and verifies it.
func Open(dir string, opts Options) (*Disk, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &Disk{dir: dir, opts: opts}
	lf, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(lf.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lf.Close()
		return nil, fmt.Errorf("store: %s is in use by another process: %w", dir, err)
	}
	d.lock = lf
	if err := d.recover(); err != nil {
		if d.f != nil {
			d.f.Close()
		}
		lf.Close()
		return nil, err
	}
	return d, nil
}

func (d *Disk) listSegments() ([]uint64, error) {
	des, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, err
	}
	var firsts []uint64
	for _, de := range des {
		name, ok := strings.CutSuffix(de.Name(), ".seg")
		if !ok || de.IsDir() {
			continue
		}
		n, err := strconv.ParseUint(name, 10, 64)
		if err != nil || n == 0 {
			continue
		}
		firsts = append(firsts, n)
	}
	sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
	return firsts, nil
}

func (d *Disk) recover() error {
	firsts, err := d.listSegments()
	if err != nil {
		return err
	}
	var tornPath string
	var lastGood int64
	for i, first := range firsts {
		if first != d.length+1 {
			return fmt.Errorf("store: segment %s should start at index %d: a segment is missing", segName(first), d.length+1)
		}
		path := filepath.Join(d.dir, segName(first))
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		seg := &segment{first: first, path: path}
		good, err := d.scan(seg, data, i == len(firsts)-1)
		if err != nil {
			return err
		}
		lastGood = good
		if good < int64(len(data)) {
			d.opts.Logger.Warn("store: cutting off a torn record at the end of the store",
				"segment", segName(first), "offset", good, "droppedBytes", int64(len(data))-good)
			tornPath = path
		}
		d.segs = append(d.segs, seg)
	}
	if tornPath != "" {
		f, err := os.OpenFile(tornPath, os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		err = f.Truncate(lastGood)
		if err == nil {
			err = d.sync(f)
		}
		f.Close()
		if err != nil {
			return err
		}
	}
	if len(d.segs) == 0 {
		return d.newSegment()
	}
	last := d.segs[len(d.segs)-1]
	f, err := os.OpenFile(last.path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	d.f, d.size = f, lastGood
	return nil
}

// scan reads one segment's records, verifying the chain as it goes, and returns
// how many leading bytes are good.
func (d *Disk) scan(seg *segment, data []byte, last bool) (int64, error) {
	off := 0
	for off < len(data) {
		t, payload, size, perr := wal.ParseRecord(data[off:])
		switch {
		case perr == nil:
		case last && errors.Is(perr, wal.ErrRecordShort):
			return int64(off), nil
		case last && errors.Is(perr, wal.ErrRecordChecksum) && off+size == len(data):
			return int64(off), nil
		default:
			return 0, &CorruptionError{filepath.Base(seg.path), int64(off), perr.Error()}
		}
		if t != recEntry {
			return 0, &CorruptionError{filepath.Base(seg.path), int64(off), fmt.Sprintf("unknown record type %d", t)}
		}
		e, err := wal.DecodeEntry(payload)
		if err != nil {
			return 0, &CorruptionError{filepath.Base(seg.path), int64(off), err.Error()}
		}
		if bad := raft.VerifyFrom(d.head, d.length+1, []raft.Entry{e}); bad != nil {
			return 0, fmt.Errorf("store: %s: %w", d.dir, bad)
		}
		if seg.count%indexStride == 0 {
			seg.offs = append(seg.offs, int64(off))
		}
		seg.count++
		d.length, d.head = e.Index, e.Hash
		off += size
	}
	return int64(off), nil
}

func (d *Disk) sync(f *os.File) error {
	if d.opts.NoSync {
		return nil
	}
	return wal.SyncFile(f)
}

// newSegment creates the segment for index Len()+1 and makes it active.
func (d *Disk) newSegment() error {
	seg := &segment{first: d.length + 1, path: filepath.Join(d.dir, segName(d.length+1))}
	f, err := os.OpenFile(seg.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if !d.opts.NoSync {
		if err := wal.SyncDir(d.dir); err != nil {
			f.Close()
			return err
		}
	}
	d.segs = append(d.segs, seg)
	d.f, d.size = f, 0
	return nil
}

// Append implements Store.
func (d *Disk) Append(e raft.Entry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	if d.f == nil {
		return errors.New("store: closed")
	}
	if bad := raft.VerifyFrom(d.head, d.length+1, []raft.Entry{e}); bad != nil {
		return fmt.Errorf("store: entry does not follow the store's last entry: %w", bad)
	}
	payload := wal.EncodeEntry(e)
	n := int64(wal.RecordHeaderSize + len(payload))
	seg := d.segs[len(d.segs)-1]
	if d.size > 0 && d.size+n > d.opts.SegmentSize {
		if err := d.rotate(); err != nil {
			d.err = err
			return err
		}
		seg = d.segs[len(d.segs)-1]
	}
	if seg.count%indexStride == 0 {
		seg.offs = append(seg.offs, d.size)
	}
	d.buf = wal.AppendRecord(d.buf, recEntry, payload)
	d.size += n
	seg.count++
	d.length, d.head = e.Index, e.Hash
	if len(d.buf) >= flushAt {
		if err := d.flush(); err != nil {
			d.err = err
			return err
		}
	}
	return nil
}

// rotate finishes the active segment (synced, so that only the last segment can
// ever end in a torn record) and starts the next.
func (d *Disk) rotate() error {
	if err := d.flush(); err != nil {
		return err
	}
	if err := d.sync(d.f); err != nil {
		return err
	}
	if err := d.f.Close(); err != nil {
		return err
	}
	return d.newSegment()
}

func (d *Disk) flush() error {
	if len(d.buf) == 0 {
		return nil
	}
	_, err := d.f.Write(d.buf)
	d.buf = d.buf[:0]
	return err
}

// Flush implements Store.
func (d *Disk) Flush() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	if err := d.flush(); err != nil {
		d.err = err
		return err
	}
	return nil
}

// Sync implements Store.
func (d *Disk) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	if d.f == nil {
		return errors.New("store: closed")
	}
	if err := d.flush(); err != nil {
		d.err = err
		return err
	}
	if err := d.sync(d.f); err != nil {
		d.err = err
		return err
	}
	return nil
}

// Len implements Store.
func (d *Disk) Len() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.length
}

// Head implements Store.
func (d *Disk) Head() raft.Hash {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.head
}

// Read implements Store. It holds the lock while it reads, so an Append waits
// for a read of at most limit entries.
func (d *Disk) Read(from uint64, limit int) ([]raft.Entry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if from == 0 {
		from = 1
	}
	if from > d.length || limit <= 0 {
		return nil, nil
	}
	if d.err != nil {
		return nil, d.err
	}
	if err := d.flush(); err != nil {
		d.err = err
		return nil, err
	}
	var out []raft.Entry
	si := sort.Search(len(d.segs), func(i int) bool { return d.segs[i].first > from }) - 1
	for ; si < len(d.segs) && len(out) < limit; si++ {
		var err error
		out, err = d.readSegment(d.segs[si], from, limit, out)
		if err != nil {
			return nil, err
		}
		from = d.segs[si].first + d.segs[si].count
	}
	return out, nil
}

// readSegment appends to out the entries of seg from index from on, up to limit
// entries in all.
func (d *Disk) readSegment(seg *segment, from uint64, limit int, out []raft.Entry) ([]raft.Entry, error) {
	f, err := os.Open(seg.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	k := (from - seg.first) / indexStride
	if _, err := f.Seek(seg.offs[k], io.SeekStart); err != nil {
		return nil, err
	}
	// Read in blocks, parsing records as they complete.
	idx := seg.first + k*indexStride
	end := seg.first + seg.count
	var carry []byte
	block := make([]byte, 256<<10)
	for idx < end && len(out) < limit {
		n, rerr := f.Read(block)
		carry = append(carry, block[:n]...)
		for idx < end && len(out) < limit {
			t, payload, size, perr := wal.ParseRecord(carry)
			if perr != nil {
				if errors.Is(perr, wal.ErrRecordShort) {
					break // the rest of the record is in the next block
				}
				return nil, &CorruptionError{filepath.Base(seg.path), 0, perr.Error()}
			}
			if t != recEntry {
				return nil, &CorruptionError{filepath.Base(seg.path), 0, "unknown record type"}
			}
			if idx >= from {
				e, err := wal.DecodeEntry(payload)
				if err != nil {
					return nil, &CorruptionError{filepath.Base(seg.path), 0, err.Error()}
				}
				out = append(out, e)
			}
			carry = carry[size:]
			idx++
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			return nil, rerr
		}
	}
	return out, nil
}

// Close implements Store. It writes what is buffered but does not sync.
func (d *Disk) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.f == nil {
		return nil
	}
	err := d.flush()
	if cerr := d.f.Close(); err == nil {
		err = cerr
	}
	d.f = nil
	if lerr := d.lock.Close(); err == nil {
		err = lerr
	}
	return err
}

// Verify re-reads entries 1 through upTo from s and checks the chain, returning
// how many it checked and the first index that does not verify.
func Verify(s Store, upTo uint64) (uint64, *raft.TamperError, error) {
	const batch = 4096
	var prev raft.Hash
	var checked uint64
	for checked < upTo {
		ents, err := s.Read(checked+1, int(min(batch, upTo-checked)))
		if err != nil {
			return checked, nil, err
		}
		if len(ents) == 0 {
			return checked, &raft.TamperError{Index: checked + 1, Reason: "the store ends early"}, nil
		}
		if bad := raft.VerifyFrom(prev, checked+1, ents); bad != nil {
			return bad.Index - 1, bad, nil
		}
		checked += uint64(len(ents))
		prev = ents[len(ents)-1].Hash
	}
	return checked, nil, nil
}

// Mem is a Store in memory, for tests and for a node without a data directory.
type Mem struct {
	mu   sync.Mutex
	ents []raft.Entry
}

// NewMem returns an empty in-memory store.
func NewMem() *Mem { return &Mem{} }

// Append implements Store.
func (m *Mem) Append(e raft.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var head raft.Hash
	if n := len(m.ents); n > 0 {
		head = m.ents[n-1].Hash
	}
	if bad := raft.VerifyFrom(head, uint64(len(m.ents))+1, []raft.Entry{e}); bad != nil {
		return fmt.Errorf("store: entry does not follow the store's last entry: %w", bad)
	}
	m.ents = append(m.ents, e)
	return nil
}

// Flush implements Store.
func (m *Mem) Flush() error { return nil }

// Sync implements Store.
func (m *Mem) Sync() error { return nil }

// Len implements Store.
func (m *Mem) Len() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.ents))
}

// Head implements Store.
func (m *Mem) Head() raft.Hash {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n := len(m.ents); n > 0 {
		return m.ents[n-1].Hash
	}
	return raft.Hash{}
}

// Read implements Store.
func (m *Mem) Read(from uint64, limit int) ([]raft.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if from == 0 {
		from = 1
	}
	if from > uint64(len(m.ents)) || limit <= 0 {
		return nil, nil
	}
	hi := min(uint64(len(m.ents)), from-1+uint64(limit))
	return append([]raft.Entry(nil), m.ents[from-1:hi]...), nil
}

// Close implements Store.
func (m *Mem) Close() error { return nil }
