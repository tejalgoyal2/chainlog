package sim

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
)

const tailLines = 60

// tracer records every observable event of a run as a text line. The lines are
// hashed as they are written, so two runs are byte-identical exactly when their
// hashes match, and the last tailLines lines are kept to show around a failure.
type tracer struct {
	h     hash.Hash
	w     io.Writer
	buf   []byte
	ring  [tailLines][]byte
	count int
}

func newTracer(w io.Writer) *tracer { return &tracer{h: sha256.New(), w: w} }

func (t *tracer) printf(at Time, format string, args ...any) {
	t.buf = fmt.Appendf(t.buf[:0], "t=%d ", at)
	t.buf = fmt.Appendf(t.buf, format, args...)
	t.buf = append(t.buf, '\n')
	t.h.Write(t.buf)
	if t.w != nil {
		t.w.Write(t.buf)
	}
	slot := t.count % tailLines
	t.ring[slot] = append(t.ring[slot][:0], t.buf...)
	t.count++
}

// sum returns the hex SHA-256 of the whole trace so far.
func (t *tracer) sum() string { return fmt.Sprintf("%x", t.h.Sum(nil)) }

// tail returns the most recent lines, oldest first.
func (t *tracer) tail() []string {
	n := t.count
	if n > tailLines {
		n = tailLines
	}
	out := make([]string, 0, n)
	for i := t.count - n; i < t.count; i++ {
		out = append(out, string(t.ring[i%tailLines]))
	}
	return out
}
