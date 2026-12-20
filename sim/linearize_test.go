package sim

import (
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/tejalgoyal2/chainlog/raft"
)

// Hand-built histories, to show the model accepts what a linearizable log can
// do and rejects what it cannot. Times are event numbers.

func appendOp(client int, cmd uint64, call, ret int) Op {
	return Op{Client: client, Kind: OpAppend, Cmd: cmd, CallSeq: call, ReturnSeq: ret, Return: Time(ret)}
}

func pendingOp(client int, cmd uint64, call int) Op {
	return Op{Client: client, Kind: OpAppend, Cmd: cmd, CallSeq: call, Return: Pending}
}

// readOp is a read that saw exactly the commands in seen, in that order.
func readOp(client, call, ret int, seen ...uint64) Op {
	var d raft.Hash
	for _, c := range seen {
		d = chainDigest(d, c)
	}
	return Op{Client: client, Kind: OpRead, CallSeq: call, ReturnSeq: ret, Return: Time(ret), Length: len(seen), Head: d}
}

func TestModelAcceptsAndRejects(t *testing.T) {
	tests := []struct {
		name string
		h    []Op
		want porcupine.CheckResult
	}{
		{"empty read", []Op{readOp(0, 1, 2)}, porcupine.Ok},
		{"read sees an append that finished before it",
			[]Op{appendOp(0, 1, 1, 2), readOp(1, 3, 4, 1)}, porcupine.Ok},
		{"read overlapping an append may see it or not",
			[]Op{appendOp(0, 1, 1, 4), readOp(1, 2, 3, 1), readOp(2, 2, 3)}, porcupine.Ok},
		{"stale read after an acknowledged append",
			[]Op{appendOp(0, 1, 1, 2), readOp(1, 3, 4)}, porcupine.Illegal},
		{"a read that goes back in time",
			[]Op{appendOp(0, 1, 1, 8), readOp(1, 2, 3, 1), readOp(2, 4, 5)}, porcupine.Illegal},
		{"read of a command nobody appended",
			[]Op{readOp(0, 1, 2, 7)}, porcupine.Illegal},
		{"appends seen in the wrong order",
			[]Op{appendOp(0, 1, 1, 2), appendOp(0, 2, 3, 4), readOp(1, 5, 6, 2, 1)}, porcupine.Illegal},
		{"pending append may have happened",
			[]Op{pendingOp(0, 1, 1), readOp(1, 2, 3, 1)}, porcupine.Ok},
		{"pending append may never have happened",
			[]Op{pendingOp(0, 1, 1), readOp(1, 2, 3), readOp(1, 4, 5)}, porcupine.Ok},
		{"pending append cannot be seen and then unseen",
			[]Op{pendingOp(0, 1, 1), readOp(1, 2, 3, 1), readOp(1, 4, 5)}, porcupine.Illegal},
		{"pending append cannot appear before it was invoked",
			[]Op{readOp(1, 1, 2, 1), pendingOp(0, 1, 3)}, porcupine.Illegal},
	}
	for _, tc := range tests {
		if got := CheckLinearizable(tc.h, time.Minute); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// A cluster with no faults must produce a clean, linearizable history.
func TestFaultFreeRunIsLinearizable(t *testing.T) {
	r := Run(Config{Seed: 11, Nodes: 3, ChaosFor: 1})
	if r.Violation != nil {
		t.Fatal(r.Violation)
	}
	if len(r.History) < 50 {
		t.Fatalf("only %d operations", len(r.History))
	}
	if res := CheckLinearizable(r.History, time.Minute); res != porcupine.Ok {
		t.Fatalf("history is %s", res)
	}
}
