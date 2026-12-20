// Package wal stores one Raft node's persistent state on disk: the hard state
// (term and vote) and the hash-chained log.
//
// # Format
//
// The store is a directory of segment files named 0000000000000001.wal,
// 0000000000000002.wal and so on, plus a LOCK file. A segment is a plain
// sequence of records and nothing else:
//
//	[length uint32][crc uint32][type uint8][payload length bytes]
//
// Integers are little-endian. length counts the payload only. crc is CRC-32C
// (Castagnoli) over the length field, the type byte and the payload, so a
// flipped length is caught the same way as a flipped payload. There are three
// record types:
//
//	entry      index, term, prevHash, hash (8+8+32+32 bytes), then the data
//	hardState  term, votedFor (8+8 bytes)
//	truncate   index (8 bytes): drop every entry past index
//
// The segments, read in order, are a history of operations. Replaying them
// rebuilds the state: later hard-state records win, a truncate record cuts the
// log back, an entry record appends. Truncation is a record, not a rewrite, so
// it works the same inside a segment and across segment boundaries, and no
// file is ever modified after it is written. The price is that nothing is
// reclaimed until snapshots exist: the files hold the whole history,
// including entries that were later truncated away.
//
// A segment is closed and a new one started once it would pass the size limit
// (64 MB by default). A single record is never split, so one oversized record
// makes an oversized segment.
//
// # Durability
//
// Save returns only after every byte it wrote has reached stable storage. A
// segment is fsynced before the next one is created, and the directory is
// fsynced after a segment is created, so a crash cannot leave the directory
// pointing at a file that is missing or ahead of the one before it.
//
// # Recovery
//
// Open replays every segment. The rules for a record that does not parse:
//
//   - The last record of the last segment may be torn by a crash: cut short,
//     or complete but failing its CRC. Open truncates the file back to the end
//     of the last good record, logs what it dropped and carries on. Save had
//     not returned for that record, so nobody was told it was durable.
//   - Anything else (a failing CRC with more data after it, a short record in
//     an earlier segment, an unknown type, an entry that does not continue the
//     log) is corruption and Open fails, naming the segment and the offset.
//   - After replay the hash chain is verified with raft.Verify. A log whose
//     records are all well-formed but whose chain is broken makes Open fail
//     with the first bad index.
//
// Two cases follow from this. A bit flip in the length field of the very last
// record that makes it claim more bytes than the file has looks exactly like a
// torn write, and is treated as one. A flip that makes the last record shorter
// leaves bytes after a bad record, which a torn write never does, so it is
// reported as corruption.
package wal
