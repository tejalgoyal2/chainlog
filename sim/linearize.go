package sim

import (
	"fmt"
	"io"
	"math"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/tejalgoyal2/chainlog/raft"
)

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
	kind OpKind
	cmd  uint64
}

type modelOutput struct {
	length int
	head   raft.Hash
}

var logModel = porcupine.Model{
	Init: func() interface{} { return logState{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		s, in, out := state.(logState), input.(modelInput), output.(modelOutput)
		if in.kind == OpAppend {
			// Pending appends have no meaningful output; they always succeed.
			return true, logState{n: s.n + 1, d: chainDigest(s.d, in.cmd)}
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
		if in.kind == OpAppend {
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
		po := porcupine.Operation{
			ClientId: o.Client,
			Input:    modelInput{kind: o.Kind, cmd: o.Cmd},
			Output:   modelOutput{length: o.Length, head: o.Head},
			Call:     int64(o.CallSeq),
			Return:   int64(o.ReturnSeq),
		}
		if o.IsPending() {
			po.Return = math.MaxInt64
		}
		ops = append(ops, po)
	}
	return ops
}

// CheckLinearizable checks a client history against the audit-log model and
// returns Ok, Illegal, or Unknown when the timeout (0 means none) expired,
// which is not a pass. Pending appends are given an infinite return time, so
// Porcupine may place them anywhere after their call, or leave them out.
func CheckLinearizable(h []Op, timeout time.Duration) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(logModel, operations(h), timeout)
}

// Visualize checks the history again, keeping the data Porcupine needs, and
// writes its interactive HTML view to w. It is slower than CheckLinearizable,
// so it is meant for histories that already failed.
func Visualize(h []Op, w io.Writer) error {
	_, info := porcupine.CheckOperationsVerbose(logModel, operations(h), 0)
	return porcupine.Visualize(logModel, info, w)
}
