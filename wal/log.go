package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/tejalgoyal2/chainlog/raft"
)

// DefaultSegmentSize is the size at which Save starts a new segment.
const DefaultSegmentSize = 64 << 20

// Options configures a Log. The zero value means the defaults.
type Options struct {
	// SegmentSize is the size after which a new segment is started. Zero means
	// DefaultSegmentSize. Small values are for tests.
	SegmentSize int64
	// Logger receives recovery messages. Nil means slog.Default().
	Logger *slog.Logger

	noSync bool // tests only: skip fsync
}

// Log is one node's durable state. It is not safe for concurrent use; the
// node runtime calls it from the single loop that drains raft.Ready.
type Log struct {
	dir  string
	opts Options

	lock *os.File // holds the directory flock
	f    *os.File // active segment, opened for append
	seq  uint64   // number of the active segment
	size int64    // bytes in the active segment, flushed or buffered
	buf  []byte   // encoded records not yet written to f

	last      uint64 // index of the last entry in the stored log
	snapIndex uint64 // the log starts right after this index
	hs        raft.HardState
	// segs lists the segments before the active one, oldest first, with the
	// highest entry index each holds. maxIdx is the same for the active one.
	segs   []segInfo
	maxIdx uint64

	err error // first write or sync failure; the Log refuses to continue
}

// Open opens the store in dir, creating it if needed, and returns the state
// to start a raft.Node from. See the package comment for the recovery rules.
func Open(dir string) (*Log, raft.Restored, error) {
	return OpenOptions(dir, Options{})
}

// OpenOptions is Open with explicit options.
func OpenOptions(dir string, opts Options) (*Log, raft.Restored, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, raft.Restored{}, err
	}
	l := &Log{dir: dir, opts: opts}
	if err := l.lockDir(); err != nil {
		return nil, raft.Restored{}, err
	}
	rs, err := l.recover()
	if err != nil {
		l.lock.Close()
		if l.f != nil {
			l.f.Close()
		}
		return nil, raft.Restored{}, err
	}
	return l, rs, nil
}

// lockDir takes an exclusive lock so two processes cannot append to the same
// segments. The lock goes away with the process, so a crash never leaves a
// stale one.
func (l *Log) lockDir() error {
	f, err := os.OpenFile(filepath.Join(l.dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return fmt.Errorf("wal: %s is in use by another process: %w", l.dir, err)
	}
	l.lock = f
	return nil
}

type segInfo struct {
	seq    uint64
	maxIdx uint64
}

func segmentName(seq uint64) string { return fmt.Sprintf("%016d.wal", seq) }

// listSegments returns the segment numbers in dir, ascending, and fails if one
// is missing from the sequence.
func listSegments(dir string) ([]uint64, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, de := range des {
		name, ok := strings.CutSuffix(de.Name(), ".wal")
		if !ok || de.IsDir() {
			continue
		}
		n, err := strconv.ParseUint(name, 10, 64)
		if err != nil || n == 0 {
			continue
		}
		seqs = append(seqs, n)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	for i := 1; i < len(seqs); i++ {
		if seqs[i] != seqs[i-1]+1 {
			return nil, fmt.Errorf("wal: segment %s is missing", segmentName(seqs[i-1]+1))
		}
	}
	return seqs, nil
}

// recover replays the segments, repairs a torn tail, verifies the hash chain
// and leaves the last segment open for appending.
func (l *Log) recover() (raft.Restored, error) {
	seqs, err := listSegments(l.dir)
	if err != nil {
		return raft.Restored{}, err
	}
	var r replayer
	var lastSize int64
	var tornPath string
	for i, seq := range seqs {
		name := segmentName(seq)
		path := filepath.Join(l.dir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			return raft.Restored{}, err
		}
		r.segMax = 0
		good, err := r.segment(name, data, i == len(seqs)-1)
		if err != nil {
			return raft.Restored{}, err
		}
		if i < len(seqs)-1 {
			l.segs = append(l.segs, segInfo{seq: seq, maxIdx: r.segMax})
		} else {
			l.maxIdx = r.segMax
		}
		lastSize = int64(good)
		if good < len(data) {
			l.opts.Logger.Warn("wal: cutting off a torn record at the end of the log",
				"segment", name, "offset", good, "droppedBytes", len(data)-good)
			tornPath = path
		}
	}
	if err := r.finish(); err != nil {
		return raft.Restored{}, fmt.Errorf("wal: %s: %w", l.dir, err)
	}
	if terr := raft.VerifyFrom(r.snap.Hash, r.snap.Index+1, r.ents); terr != nil {
		return raft.Restored{}, fmt.Errorf("wal: log in %s is tampered with: %w", l.dir, terr)
	}
	// Cut the tail only after the log has passed every check, so a failed
	// Open leaves the files as they were found.
	if tornPath != "" {
		if err := l.cutTail(tornPath, lastSize); err != nil {
			return raft.Restored{}, err
		}
	}

	if len(seqs) == 0 {
		l.seq = 1
		if err := l.createSegment(); err != nil {
			return raft.Restored{}, err
		}
	} else {
		l.seq = seqs[len(seqs)-1]
		f, err := os.OpenFile(filepath.Join(l.dir, segmentName(l.seq)), os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return raft.Restored{}, err
		}
		l.f, l.size = f, lastSize
	}
	l.last, l.snapIndex, l.hs = r.last(), r.snap.Index, r.hs
	return raft.Restored{HardState: r.hs, Snapshot: r.snap, Entries: r.ents}, nil
}

// cutTail truncates path to size and makes the cut durable, so the next crash
// cannot bring the torn bytes back in front of new records.
func (l *Log) cutTail(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}
	return l.sync(f)
}

func (l *Log) sync(f *os.File) error {
	if l.opts.noSync {
		return nil
	}
	return syncFile(f)
}

// createSegment creates segment l.seq, makes its directory entry durable and
// makes it the active segment.
func (l *Log) createSegment() error {
	path := filepath.Join(l.dir, segmentName(l.seq))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if !l.opts.noSync {
		if err := syncDir(l.dir); err != nil {
			f.Close()
			return err
		}
	}
	l.f, l.size = f, 0
	return nil
}

// Save persists hs (when non-nil) and ents, with the semantics of raft.Ready:
// when ents is not empty, the stored log is cut back to ents[0].Index-1 and
// ents are appended. Save returns only once all of it is durable.
//
// After an error the on-disk state is unknown (a failed fsync may have dropped
// pages the kernel then reports as clean), so every later call fails with the
// same error. The caller should stop the node and reopen the Log.
func (l *Log) Save(hs *raft.HardState, ents []raft.Entry) error {
	if l.err != nil {
		return l.err
	}
	if l.f == nil {
		return errors.New("wal: log is closed")
	}
	if len(ents) > 0 {
		if first := ents[0].Index; first <= l.snapIndex || first > l.last+1 {
			return fmt.Errorf("wal: entries start at index %d, but the log holds %d to %d", first, l.snapIndex+1, l.last)
		}
		for i := 1; i < len(ents); i++ {
			if ents[i].Index != ents[i-1].Index+1 {
				return fmt.Errorf("wal: entries are not contiguous at index %d", ents[i].Index)
			}
		}
		for _, e := range ents {
			if len(e.Data) > maxPayload-entryFixedSize {
				return fmt.Errorf("wal: entry %d is %d bytes, over the limit", e.Index, len(e.Data))
			}
		}
	}
	if hs == nil && len(ents) == 0 {
		return nil
	}

	if err := l.write(hs, ents); err != nil {
		l.err = fmt.Errorf("wal: save failed, log is unusable until reopened: %w", err)
		return l.err
	}
	if hs != nil {
		l.hs = *hs
	}
	if len(ents) > 0 {
		l.last = ents[len(ents)-1].Index
	}
	return nil
}

// SaveSnapshot records that the entries up to s.Index are held by the audit
// store, durably, and that the log starts after them. It returns only once the
// record is on stable storage, and then deletes the segments that hold nothing
// above s.Index.
//
// s.Index is either inside the stored log (a compaction: the entries up to it
// are dropped) or past its end or at an entry with another hash (a snapshot
// installed from a leader: the whole log is replaced by an empty one that starts
// after it). Records are never rewritten, so the segments are deleted oldest
// first and never the active one; and the hard state is written again
// first, because the segment that held it may be the one that goes.
func (l *Log) SaveSnapshot(s raft.Snapshot) error {
	if l.err != nil {
		return l.err
	}
	if l.f == nil {
		return errors.New("wal: log is closed")
	}
	if s.Index < l.snapIndex {
		return fmt.Errorf("wal: snapshot at %d is below the one at %d", s.Index, l.snapIndex)
	}
	if err := l.writeSnapshot(s); err != nil {
		l.err = fmt.Errorf("wal: save failed, log is unusable until reopened: %w", err)
		return l.err
	}
	l.snapIndex = s.Index
	if s.Index > l.last {
		l.last = s.Index
	}
	return l.dropSegments(s.Index)
}

func (l *Log) writeSnapshot(s raft.Snapshot) error {
	if err := l.emit(recSnapshot, snapshotPayload(s)); err != nil {
		return err
	}
	if err := l.emit(recHardState, hardStatePayload(l.hs)); err != nil {
		return err
	}
	if err := l.flush(); err != nil {
		return err
	}
	return l.sync(l.f)
}

// dropSegments removes the oldest segments whose entries all lie at or below
// index. The active segment stays, and so does any segment after one that must
// stay, so what is left is a run of consecutive segments.
func (l *Log) dropSegments(index uint64) error {
	n := 0
	for n < len(l.segs) && l.segs[n].maxIdx <= index {
		if err := os.Remove(filepath.Join(l.dir, segmentName(l.segs[n].seq))); err != nil {
			return err
		}
		n++
	}
	if n == 0 {
		return nil
	}
	l.segs = l.segs[n:]
	if l.opts.noSync {
		return nil
	}
	return syncDir(l.dir)
}

// Segments returns how many segment files the log holds.
func (l *Log) Segments() int { return len(l.segs) + 1 }

func (l *Log) write(hs *raft.HardState, ents []raft.Entry) error {
	if hs != nil {
		if err := l.emit(recHardState, hardStatePayload(*hs)); err != nil {
			return err
		}
	}
	if len(ents) > 0 {
		if keep := ents[0].Index - 1; keep < l.last {
			if err := l.emit(recTruncate, truncatePayload(keep)); err != nil {
				return err
			}
		}
		for _, e := range ents {
			if err := l.emit(recEntry, entryPayload(e)); err != nil {
				return err
			}
		}
	}
	if err := l.flush(); err != nil {
		return err
	}
	return l.sync(l.f)
}

// emit buffers one record, first rotating to a new segment if it would push a
// non-empty segment past the size limit.
func (l *Log) emit(t recType, payload []byte) error {
	n := int64(headerSize + len(payload))
	if l.size > 0 && l.size+n > l.opts.SegmentSize {
		if err := l.rotate(); err != nil {
			return err
		}
	}
	l.buf = appendRecord(l.buf, t, payload)
	l.size += n
	if t == recEntry {
		l.maxIdx = max(l.maxIdx, binary.LittleEndian.Uint64(payload))
	}
	return nil
}

func (l *Log) flush() error {
	if len(l.buf) == 0 {
		return nil
	}
	_, err := l.f.Write(l.buf)
	l.buf = l.buf[:0]
	return err
}

// rotate finishes the active segment and starts the next. The old segment is
// fsynced first: only the last segment may end in a torn record, so an earlier
// one must be complete on disk before anything is written after it.
func (l *Log) rotate() error {
	if err := l.flush(); err != nil {
		return err
	}
	if err := l.sync(l.f); err != nil {
		return err
	}
	if err := l.f.Close(); err != nil {
		return err
	}
	l.segs = append(l.segs, segInfo{seq: l.seq, maxIdx: l.maxIdx})
	l.maxIdx = 0
	l.seq++
	return l.createSegment()
}

// Close releases the directory lock and the open segment. Everything Save
// accepted is already durable, so Close has nothing left to flush.
func (l *Log) Close() error {
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	if lerr := l.lock.Close(); err == nil {
		err = lerr
	}
	return err
}
