// Package lincheck is the sequential specification of the audit log and the
// Porcupine check built on it. The simulator and the real-process chaos driver
// both record client histories and check them here, so a verdict means the same
// thing in both.
package lincheck

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/tejalgoyal2/chainlog/raft"
)

// Kind is the kind of a client operation.
type Kind uint8

// Client operations.
const (
	Append Kind = iota + 1
	Read
)

// Pending is the return time of an operation whose outcome the client never
// learned.
const Pending = int64(math.MaxInt64)

// Op is one client operation. Call and Return are any strictly ordered
// timestamps, such as simulator event numbers or monotonic nanoseconds. Two
// equal timestamps count as concurrent.
type Op struct {
	Client       int
	Kind         Kind
	Cmd          uint64 // Append: the command id, unique per logical write
	Call, Return int64  // Return is Pending when the client never saw an answer

	// Read: the commands the read saw, as a count and the digest chained over
	// their ids (see Digest).
	Length int
	Head   raft.Hash
}

// Digest extends the digest of a command prefix by one command id. A read that
// saw the right commands in the right order, and only those, returns the
// digest the model expects.
func Digest(prev raft.Hash, cmd uint64) raft.Hash {
	var b [32 + 8]byte
	copy(b[:], prev[:])
	binary.BigEndian.PutUint64(b[32:], cmd)
	return sha256.Sum256(b[:])
}

// SetDigest is Digest for a model that ignores order: it XORs in the SHA-256 of
// the command id, so the digest depends only on which commands were applied.
func SetDigest(prev raft.Hash, cmd uint64) raft.Hash {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], cmd)
	h := sha256.Sum256(b[:])
	for i := range prev {
		prev[i] ^= h[i]
	}
	return prev
}

// The sequential specification of the audit log, as Porcupine sees it.
//
// State is the committed prefix reduced to what a client can observe: how many
// commands it holds and a digest chained over their ids in order. Append adds
// one command. Read returns the state, and is legal only if the state it names
// is exactly the model's. A history is linearizable if every operation can be
// given a single instant between its call and its return such that replaying
// the operations in instant order satisfies the specification.
//
// Why the digest and not the Raft head hash: the Raft hash covers term and
// index, and the model cannot know those for an Append whose answer never came.
// The digest depends only on the command ids and their order, which the model
// does know, and it still changes if a read sees a different order or a
// different set. The hash chain itself is checked by its own invariant.
type logState struct {
	n int
	d raft.Hash
}

type modelInput struct {
	kind Kind
	cmd  uint64
}

type modelOutput struct {
	length int
	head   raft.Hash
}

// Start is the state a history begins in: the commands already in the log and
// their digest. The zero value is an empty log. A checker that splits a long
// history at a point where no operation is in flight begins each part where
// the previous one ended.
//
// Unordered selects the set model: the state's digest is built with SetDigest,
// so permutations of concurrent appends reach the same state and Porcupine can
// merge them. That makes long histories with many concurrent clients cheap to
// check, but the model then no longer notices appends that took effect in an
// order real time forbids. A caller that uses it must check that order itself.
// The callers' Read heads must be built with the matching digest function.
type Start struct {
	Length    int
	Head      raft.Hash
	Unordered bool
}

func newModel(start Start) porcupine.Model {
	m := baseModel
	m.Init = func() interface{} { return logState{n: start.Length, d: start.Head} }
	if start.Unordered {
		m.Step = func(state, input, output interface{}) (bool, interface{}) {
			s, in, out := state.(logState), input.(modelInput), output.(modelOutput)
			if in.kind == Append {
				return true, logState{n: s.n + 1, d: SetDigest(s.d, in.cmd)}
			}
			return out.length == s.n && out.head == s.d, s
		}
	}
	return m
}

var baseModel = porcupine.Model{
	Step: func(state, input, output interface{}) (bool, interface{}) {
		s, in, out := state.(logState), input.(modelInput), output.(modelOutput)
		if in.kind == Append {
			// Pending appends have no meaningful output; they always succeed.
			return true, logState{n: s.n + 1, d: Digest(s.d, in.cmd)}
		}
		return out.length == s.n && out.head == s.d, s
	},
	Equal: func(a, b interface{}) bool { return a.(logState) == b.(logState) },
	Hash: func(state interface{}) uint64 {
		s := state.(logState)
		var h uint64
		for i := 0; i < 8; i++ {
			h = h<<8 | uint64(s.d[i])
		}
		return h ^ uint64(s.n)
	},
	DescribeOperation: func(input, output interface{}) string {
		in, out := input.(modelInput), output.(modelOutput)
		if in.kind == Append {
			return fmt.Sprintf("Append(cmd %d)", in.cmd)
		}
		return fmt.Sprintf("Read() -> %d commands, head %x", out.length, out.head[:4])
	},
	DescribeState: func(state interface{}) string {
		s := state.(logState)
		return fmt.Sprintf("%d commands, head %x", s.n, s.d[:4])
	},
}

func operations(h []Op) []porcupine.Operation {
	ops := make([]porcupine.Operation, 0, len(h))
	for _, o := range h {
		ops = append(ops, porcupine.Operation{
			ClientId: o.Client,
			Input:    modelInput{kind: o.Kind, cmd: o.Cmd},
			Output:   modelOutput{length: o.Length, head: o.Head},
			Call:     o.Call,
			Return:   o.Return, // Pending is MaxInt64: after everything else
		})
	}
	return ops
}

// Check checks a client history against the audit-log model and returns Ok,
// Illegal, or Unknown when the timeout (0 means none) expired, which is not a
// pass. Pending appends have an infinite return time, so Porcupine may place
// them anywhere after their call, or leave them out.
func Check(h []Op, timeout time.Duration) porcupine.CheckResult {
	return CheckFrom(Start{}, h, timeout)
}

// CheckFrom is Check for a history that begins in start instead of an empty
// log.
func CheckFrom(start Start, h []Op, timeout time.Duration) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(newModel(start), operations(h), timeout)
}

// Visualize checks the history again, keeping the data Porcupine needs, and
// writes its interactive HTML view to w. It is slower than Check, so it is
// meant for histories that already failed.
func Visualize(h []Op, w io.Writer) error { return VisualizeFrom(Start{}, h, w) }

// VisualizeFrom is Visualize for a history that begins in start.
func VisualizeFrom(start Start, h []Op, w io.Writer) error {
	m := newModel(start)
	_, info := porcupine.CheckOperationsVerbose(m, operations(h), 0)
	return porcupine.Visualize(m, info, w)
}
