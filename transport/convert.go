// Package transport carries chainlog over gRPC: Raft messages between nodes
// and the client API (Append, Read, Status, Verify) to users.
package transport

import (
	"fmt"

	"github.com/tejalgoyal2/chainlog/raft"
	"github.com/tejalgoyal2/chainlog/transport/pb"
)

var msgTypeToPB = map[raft.MsgType]pb.MsgType{
	raft.MsgVote:        pb.MsgType_MSG_VOTE,
	raft.MsgVoteResp:    pb.MsgType_MSG_VOTE_RESP,
	raft.MsgApp:         pb.MsgType_MSG_APP,
	raft.MsgAppResp:     pb.MsgType_MSG_APP_RESP,
	raft.MsgPreVote:     pb.MsgType_MSG_PRE_VOTE,
	raft.MsgPreVoteResp: pb.MsgType_MSG_PRE_VOTE_RESP,
	raft.MsgSnap:        pb.MsgType_MSG_SNAP,
}

var msgTypeFromPB = map[pb.MsgType]raft.MsgType{
	pb.MsgType_MSG_VOTE:          raft.MsgVote,
	pb.MsgType_MSG_VOTE_RESP:     raft.MsgVoteResp,
	pb.MsgType_MSG_APP:           raft.MsgApp,
	pb.MsgType_MSG_APP_RESP:      raft.MsgAppResp,
	pb.MsgType_MSG_PRE_VOTE:      raft.MsgPreVote,
	pb.MsgType_MSG_PRE_VOTE_RESP: raft.MsgPreVoteResp,
	pb.MsgType_MSG_SNAP:          raft.MsgSnap,
}

// toPB converts a raft message to its wire form. Entry data is not copied: the
// message is serialised right away, before the raft goroutine can touch it.
func toPB(m raft.Message) *pb.Message {
	out := &pb.Message{
		Type:          msgTypeToPB[m.Type],
		From:          uint64(m.From),
		To:            uint64(m.To),
		Term:          m.Term,
		LastLogIndex:  m.LastLogIndex,
		LastLogTerm:   m.LastLogTerm,
		PrevLogIndex:  m.PrevLogIndex,
		PrevLogTerm:   m.PrevLogTerm,
		PrevHash:      m.PrevHash[:],
		LeaderCommit:  m.LeaderCommit,
		Granted:       m.Granted,
		Success:       m.Success,
		MatchIndex:    m.MatchIndex,
		ConflictIndex: m.ConflictIndex,
		ConflictTerm:  m.ConflictTerm,
		ChainFault:    m.ChainFault,
		ReadRound:     m.ReadRound,
	}
	if m.Type == raft.MsgSnap {
		out.Snap = &pb.Snapshot{Index: m.Snap.Index, Term: m.Snap.Term, Hash: m.Snap.Hash[:], Meta: m.Snap.Meta}
	}
	if len(m.Entries) > 0 {
		out.Entries = make([]*pb.Entry, len(m.Entries))
		for i, e := range m.Entries {
			out.Entries[i] = &pb.Entry{
				Index: e.Index, Term: e.Term, Data: e.Data,
				PrevHash: e.PrevHash[:], Hash: e.Hash[:],
			}
		}
	}
	return out
}

// fromPB converts a received message. It rejects what a well-formed peer never
// sends (an unknown type, a hash that is not 32 bytes) instead of letting the
// raft core see it.
func fromPB(m *pb.Message) (raft.Message, error) {
	typ, ok := msgTypeFromPB[m.GetType()]
	if !ok {
		return raft.Message{}, fmt.Errorf("transport: unknown message type %v", m.GetType())
	}
	out := raft.Message{
		Type:          typ,
		From:          raft.ID(m.GetFrom()),
		To:            raft.ID(m.GetTo()),
		Term:          m.GetTerm(),
		LastLogIndex:  m.GetLastLogIndex(),
		LastLogTerm:   m.GetLastLogTerm(),
		PrevLogIndex:  m.GetPrevLogIndex(),
		PrevLogTerm:   m.GetPrevLogTerm(),
		LeaderCommit:  m.GetLeaderCommit(),
		Granted:       m.GetGranted(),
		Success:       m.GetSuccess(),
		MatchIndex:    m.GetMatchIndex(),
		ConflictIndex: m.GetConflictIndex(),
		ConflictTerm:  m.GetConflictTerm(),
		ChainFault:    m.GetChainFault(),
		ReadRound:     m.GetReadRound(),
	}
	var err error
	if out.PrevHash, err = toHash(m.GetPrevHash()); err != nil {
		return raft.Message{}, err
	}
	if sn := m.GetSnap(); sn != nil {
		out.Snap = raft.Snapshot{Index: sn.GetIndex(), Term: sn.GetTerm(), Meta: sn.GetMeta()}
		if out.Snap.Hash, err = toHash(sn.GetHash()); err != nil {
			return raft.Message{}, err
		}
	}
	if n := len(m.GetEntries()); n > 0 {
		out.Entries = make([]raft.Entry, n)
		for i, e := range m.GetEntries() {
			re := raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Data: e.GetData()}
			if re.PrevHash, err = toHash(e.GetPrevHash()); err != nil {
				return raft.Message{}, err
			}
			if re.Hash, err = toHash(e.GetHash()); err != nil {
				return raft.Message{}, err
			}
			out.Entries[i] = re
		}
	}
	return out, nil
}

// toHash accepts an empty field as the zero hash (proto3 omits zero values it
// can, and the first entry chains onto the zero hash) and otherwise requires
// exactly 32 bytes.
func toHash(b []byte) (raft.Hash, error) {
	var h raft.Hash
	switch len(b) {
	case 0:
	case len(h):
		copy(h[:], b)
	default:
		return h, fmt.Errorf("transport: hash is %d bytes, want %d", len(b), len(h))
	}
	return h, nil
}
