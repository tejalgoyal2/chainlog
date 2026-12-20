package main

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/tejalgoyal2/chainlog/lincheck"
	"github.com/tejalgoyal2/chainlog/raft"
)

// newCanon builds the canonical log for a history: index 1 is a no-op, then one
// entry per command in order, as the nodes would hold it.
func newCanon(cmds ...uint64) *canon {
	c := &canon{digest: []raft.Hash{{}}, first: map[seqKey]uint64{}}
	add := func(cmd uint64) {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(len(c.hashAt)))
		c.hashAt = append(c.hashAt, sha256.Sum256(b[:]))
		if cmd != 0 {
			c.effCmds = append(c.effCmds, cmd)
			c.digest = append(c.digest, lincheck.SetDigest(c.digest[len(c.digest)-1], cmd))
			c.first[seqKey{client: cmd >> 40, seq: cmd & (1<<40 - 1)}] = uint64(len(c.hashAt))
		}
		c.jAt = append(c.jAt, int32(len(c.effCmds)))
	}
	add(0)
	for _, cmd := range cmds {
		add(cmd)
	}
	return c
}

func cmdID(client int, seq uint64) uint64 { return uint64(client+1)<<40 | seq }

func appendOp(client int, seq uint64, call, ret int64, epoch int) op {
	return op{client: client, kind: lincheck.Append, seq: seq, cmd: cmdID(client, seq), call: call, ret: ret, epoch: epoch}
}

// readOp is a read that saw the log through index length of c.
func readOp(c *canon, client int, call, ret int64, length uint64, epoch int) op {
	o := op{client: client, kind: lincheck.Read, call: call, ret: ret, epoch: epoch, length: length}
	if length > 0 {
		o.head = c.hashAt[length-1]
	}
	return o
}

func runChecks(t *testing.T, c *canon, ops ...op) *result {
	t.Helper()
	res := &result{}
	w := &worker{ops: ops}
	ws := buildWindows(c, []*worker{w}, 1, res)
	checkWindows(ws, time.Minute, t.TempDir(), res)
	return res
}

func TestChecksAcceptLegalHistory(t *testing.T) {
	c := newCanon(cmdID(0, 1), cmdID(0, 2))
	res := runChecks(t, c,
		appendOp(0, 1, 0, 10, 0),
		readOp(c, 0, 20, 30, 2, 0), // the no-op and the first append
		appendOp(0, 2, 40, 50, 0),
		readOp(c, 0, 60, 70, 3, 0),
	)
	if len(res.problems) != 0 || res.windowsOK != 1 {
		t.Fatalf("legal history rejected: %+v", res)
	}
}

func TestChecksCatchStaleRead(t *testing.T) {
	c := newCanon(cmdID(0, 1))
	res := runChecks(t, c,
		appendOp(0, 1, 0, 10, 0),
		readOp(c, 1, 20, 30, 1, 0), // only the no-op, after the append was acknowledged
	)
	if res.windowsIllegal != 1 {
		t.Fatalf("a read that missed an acknowledged append was accepted: %+v", res)
	}
}

func TestChecksCatchReadGoingBackwards(t *testing.T) {
	c := newCanon(cmdID(0, 1))
	res := runChecks(t, c,
		appendOp(0, 1, 0, 100, 0),
		readOp(c, 1, 10, 20, 2, 0),
		readOp(c, 2, 30, 40, 1, 0),
	)
	if res.windowsIllegal != 1 {
		t.Fatalf("a read that went backwards was accepted: %+v", res)
	}
}

func TestChecksCatchRealTimeOrderViolation(t *testing.T) {
	// The log holds seq 2 before seq 1, but seq 1 was acknowledged before seq 2
	// was invoked.
	c := newCanon(cmdID(1, 1), cmdID(0, 1))
	res := runChecks(t, c,
		appendOp(0, 1, 0, 10, 0),
		appendOp(1, 1, 20, 30, 0),
	)
	if len(res.problems) == 0 || !strings.Contains(res.problems[0], "real-time order") {
		t.Fatalf("log order against real time was accepted: %+v", res.problems)
	}
}

func TestChecksCatchHeadNotInLog(t *testing.T) {
	c := newCanon(cmdID(0, 1))
	bad := readOp(c, 0, 20, 30, 2, 0)
	bad.head[0] ^= 1
	res := runChecks(t, c, appendOp(0, 1, 0, 10, 0), bad)
	if len(res.problems) == 0 || res.windowsIllegal != 1 {
		t.Fatalf("a read with a head hash outside the log was accepted: %+v", res)
	}
}

func TestCheckAcksFindsLostWrite(t *testing.T) {
	c := newCanon(cmdID(0, 1))
	id := uint64(7)
	ok := op{client: 0, kind: lincheck.Append, seq: 1, cmd: cmdID(0, 1), ret: 5, index: 2, hash: c.hashAt[1]}
	c.first[seqKey{id, 1}] = 2
	lost := op{client: 0, kind: lincheck.Append, seq: 2, cmd: cmdID(0, 2), ret: 6, index: 3, hash: raft.Hash{1}}
	res := &result{}
	checkAcks(c, nil, []uint64{id}, []*worker{{ops: []op{ok, lost}}}, &failoverProbe{}, res)
	if res.acksChecked != 2 || res.lostWrites != 1 {
		t.Fatalf("checked %d, lost %d; want 2 and 1", res.acksChecked, res.lostWrites)
	}
}
