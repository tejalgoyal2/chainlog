package raft

import (
	"encoding/hex"
	"strconv"
)

// Short renders the first four bytes of a hash, enough for a trace line.
func (h Hash) Short() string { return hex.EncodeToString(h[:4]) }

// String renders a message compactly and deterministically, for traces.
func (m Message) String() string {
	b := make([]byte, 0, 64)
	b = append(b, m.Type.String()...)
	b = append(b, ' ')
	b = strconv.AppendUint(b, uint64(m.From), 10)
	b = append(b, '>')
	b = strconv.AppendUint(b, uint64(m.To), 10)
	b = append(b, " t="...)
	b = strconv.AppendUint(b, m.Term, 10)
	switch m.Type {
	case MsgVote, MsgPreVote:
		b = append(b, " last="...)
		b = strconv.AppendUint(b, m.LastLogIndex, 10)
		b = append(b, '/')
		b = strconv.AppendUint(b, m.LastLogTerm, 10)
	case MsgVoteResp, MsgPreVoteResp:
		b = append(b, " granted="...)
		b = strconv.AppendBool(b, m.Granted)
	case MsgApp:
		b = append(b, " prev="...)
		b = strconv.AppendUint(b, m.PrevLogIndex, 10)
		b = append(b, '/')
		b = strconv.AppendUint(b, m.PrevLogTerm, 10)
		b = append(b, " n="...)
		b = strconv.AppendInt(b, int64(len(m.Entries)), 10)
		b = append(b, " commit="...)
		b = strconv.AppendUint(b, m.LeaderCommit, 10)
	case MsgSnap:
		b = append(b, " snap="...)
		b = strconv.AppendUint(b, m.Snap.Index, 10)
		b = append(b, '/')
		b = strconv.AppendUint(b, m.Snap.Term, 10)
	case MsgAppResp:
		b = append(b, " ok="...)
		b = strconv.AppendBool(b, m.Success)
		b = append(b, " match="...)
		b = strconv.AppendUint(b, m.MatchIndex, 10)
		if !m.Success {
			b = append(b, " conflict="...)
			b = strconv.AppendUint(b, m.ConflictIndex, 10)
			b = append(b, '/')
			b = strconv.AppendUint(b, m.ConflictTerm, 10)
		}
		if m.ChainFault {
			b = append(b, " CHAINFAULT"...)
		}
	}
	return string(b)
}
