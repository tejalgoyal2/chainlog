package node

import "encoding/binary"

// Entry payload layout. Every client entry carries a small header ahead of the
// caller's bytes, so that every replica can tell, from the log alone, whether
// an entry repeats an earlier request:
//
//	[version uint8 = 1][client id uint64][sequence uint64][data ...]
//
// Integers are big-endian. Client id 0 means "no session": the entry is never
// treated as a duplicate. Raft's own no-ops have no payload and are not
// client entries.
const (
	payloadVersion = 1
	headerLen      = 1 + 8 + 8
)

func encodePayload(clientID, seq uint64, data []byte) []byte {
	b := make([]byte, headerLen, headerLen+len(data))
	b[0] = payloadVersion
	binary.BigEndian.PutUint64(b[1:], clientID)
	binary.BigEndian.PutUint64(b[9:], seq)
	return append(b, data...)
}

// decodePayload splits an entry payload. ok is false for anything that is not
// a version 1 client entry, such as a no-op.
func decodePayload(p []byte) (clientID, seq uint64, data []byte, ok bool) {
	if len(p) < headerLen || p[0] != payloadVersion {
		return 0, 0, nil, false
	}
	return binary.BigEndian.Uint64(p[1:]), binary.BigEndian.Uint64(p[9:]), p[headerLen:], true
}

// DecodePayload splits the data of an applied entry into the client id,
// sequence number and the caller's bytes. ok is false for entries that are not
// client entries, such as Raft's no-ops.
func DecodePayload(p []byte) (clientID, seq uint64, data []byte, ok bool) {
	return decodePayload(p)
}
