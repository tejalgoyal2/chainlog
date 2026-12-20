package sim

import (
	"io"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/tejalgoyal2/chainlog/lincheck"
	"github.com/tejalgoyal2/chainlog/raft"
)

// The sequential model of the log lives in package lincheck, shared with the
// real-process chaos driver. This file turns the simulator's history into it.

// chainDigest extends the digest of a command prefix by one command id.
func chainDigest(prev raft.Hash, cmd uint64) raft.Hash { return lincheck.Digest(prev, cmd) }

// history converts the simulator's operations. Call and return times are
// simulator event numbers, not milliseconds: several events share a
// millisecond, and equal timestamps count as concurrent, which would hide a
// stale read that began in the same millisecond as an acknowledgement.
func history(h []Op) []lincheck.Op {
	out := make([]lincheck.Op, len(h))
	for i, o := range h {
		kind := lincheck.Append
		if o.Kind == OpRead {
			kind = lincheck.Read
		}
		lo := lincheck.Op{Client: o.Client, Kind: kind, Cmd: o.Cmd, Call: int64(o.CallSeq), Return: int64(o.ReturnSeq), Length: o.Length, Head: o.Head}
		if o.IsPending() {
			lo.Return = lincheck.Pending
		}
		out[i] = lo
	}
	return out
}

// CheckLinearizable checks a client history against the audit-log model and
// returns Ok, Illegal, or Unknown when the timeout (0 means none) expired,
// which is not a pass.
func CheckLinearizable(h []Op, timeout time.Duration) porcupine.CheckResult {
	return lincheck.Check(history(h), timeout)
}

// Visualize writes Porcupine's interactive HTML view of the history to w. It is
// slower than CheckLinearizable, so it is meant for histories that failed.
func Visualize(h []Op, w io.Writer) error { return lincheck.Visualize(history(h), w) }
