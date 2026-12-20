package transport

import (
	"reflect"
	"testing"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Every field of raft.Message must survive the wire form, ReadRound included:
// a field dropped here would break ReadIndex only across real nodes, where no
// simulator test can see it.
func TestMessageRoundTrip(t *testing.T) {
	in := raft.Message{
		Type: raft.MsgApp, From: 1, To: 2, Term: 7,
		LastLogIndex: 3, LastLogTerm: 4,
		PrevLogIndex: 5, PrevLogTerm: 6, PrevHash: raft.Hash{1, 2, 3},
		Entries: []raft.Entry{
			{Index: 6, Term: 7, Data: []byte("a"), PrevHash: raft.Hash{1, 2, 3}, Hash: raft.Hash{9}},
		},
		LeaderCommit: 5, Granted: true, Success: true,
		MatchIndex: 8, ConflictIndex: 9, ConflictTerm: 10, ChainFault: true,
		ReadRound: 11,
	}
	out, err := fromPB(toPB(in))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip changed the message:\n in  %+v\n out %+v", in, out)
	}
}

// Every message type must have a wire form, the pre-vote pair included: a type
// missing from the maps would be sent as "unspecified" and refused on arrival,
// so a cluster with pre-vote on could never elect anyone.
func TestEveryMessageTypeRoundTrips(t *testing.T) {
	for _, typ := range []raft.MsgType{raft.MsgVote, raft.MsgVoteResp, raft.MsgApp, raft.MsgAppResp, raft.MsgPreVote, raft.MsgPreVoteResp} {
		in := raft.Message{Type: typ, From: 1, To: 2, Term: 9, LastLogIndex: 4, LastLogTerm: 3, Granted: true}
		out, err := fromPB(toPB(in))
		if err != nil {
			t.Fatalf("%v: %v", typ, err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("%v: round trip changed the message:\n in  %+v\n out %+v", typ, in, out)
		}
	}
}
