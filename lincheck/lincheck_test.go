package lincheck

import (
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/tejalgoyal2/chainlog/raft"
)

func digest(cmds ...uint64) raft.Hash {
	var d raft.Hash
	for _, c := range cmds {
		d = Digest(d, c)
	}
	return d
}

func app(client int, cmd uint64, call, ret int64) Op {
	return Op{Client: client, Kind: Append, Cmd: cmd, Call: call, Return: ret}
}

func read(client int, call, ret int64, cmds ...uint64) Op {
	return Op{Client: client, Kind: Read, Call: call, Return: ret, Length: len(cmds), Head: digest(cmds...)}
}

func TestCheck(t *testing.T) {
	tests := []struct {
		name string
		h    []Op
		want porcupine.CheckResult
	}{
		{"read after append sees it", []Op{app(1, 1, 0, 10), read(2, 20, 30, 1)}, porcupine.Ok},
		{"stale read after acknowledged append", []Op{app(1, 1, 0, 10), read(2, 20, 30)}, porcupine.Illegal},
		{"concurrent read may miss the append", []Op{app(1, 1, 0, 30), read(2, 10, 20)}, porcupine.Ok},
		{"reads never go backwards", []Op{app(1, 1, 0, 100), read(2, 10, 20, 1), read(3, 30, 40)}, porcupine.Illegal},
		{"order of acknowledged appends is real-time order", []Op{app(1, 1, 0, 10), app(2, 2, 20, 30), read(3, 40, 50, 2, 1)}, porcupine.Illegal},
		{"pending append may be left out", []Op{{Client: 1, Kind: Append, Cmd: 1, Call: 0, Return: Pending}, read(2, 10, 20)}, porcupine.Ok},
		{"pending append may have happened", []Op{{Client: 1, Kind: Append, Cmd: 1, Call: 0, Return: Pending}, read(2, 10, 20, 1)}, porcupine.Ok},
	}
	for _, tc := range tests {
		if got := Check(tc.h, time.Minute); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A history cut at a quiet point and checked from the state the earlier part
// ended in gives the same verdicts as the whole.
func TestCheckFrom(t *testing.T) {
	start := Start{Length: 2, Head: digest(1, 2)}
	if got := CheckFrom(start, []Op{app(1, 3, 0, 10), read(2, 20, 30, 1, 2, 3)}, time.Minute); got != porcupine.Ok {
		t.Errorf("legal continuation: got %v", got)
	}
	if got := CheckFrom(start, []Op{app(1, 3, 0, 10), read(2, 20, 30, 1, 2)}, time.Minute); got != porcupine.Illegal {
		t.Errorf("stale read after the start state: got %v", got)
	}
}

func setRead(client int, call, ret int64, cmds ...uint64) Op {
	var d raft.Hash
	for _, c := range cmds {
		d = SetDigest(d, c)
	}
	return Op{Client: client, Kind: Read, Call: call, Return: ret, Length: len(cmds), Head: d}
}

// The set model gives the same verdicts as the chained one for reads, and
// accepts a read that saw two concurrent appends in either order.
func TestCheckUnordered(t *testing.T) {
	u := Start{Unordered: true}
	tests := []struct {
		name string
		h    []Op
		want porcupine.CheckResult
	}{
		{"read sees both concurrent appends", []Op{app(1, 1, 0, 30), app(2, 2, 0, 30), setRead(3, 40, 50, 2, 1)}, porcupine.Ok},
		{"stale read after acknowledged append", []Op{app(1, 1, 0, 10), setRead(2, 20, 30)}, porcupine.Illegal},
		{"reads never go backwards", []Op{app(1, 1, 0, 100), setRead(2, 10, 20, 1), setRead(3, 30, 40)}, porcupine.Illegal},
		{"read of a command nobody appended", []Op{app(1, 1, 0, 10), setRead(2, 20, 30, 1, 9)}, porcupine.Illegal},
	}
	for _, tc := range tests {
		if got := CheckFrom(u, tc.h, time.Minute); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
