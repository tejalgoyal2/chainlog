package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/tejalgoyal2/chainlog/lincheck"
)

// summary is the run's result, printed and saved as JSON.
type summary struct {
	Seed               uint64   `json:"seed"`
	DurationSeconds    float64  `json:"duration_seconds"`
	Operations         int      `json:"operations"`
	AppendsAcked       int      `json:"appends_acknowledged"`
	Reads              int      `json:"reads"`
	Kills              int      `json:"kills"`
	LeaderKills        int      `json:"leader_kills"`
	Pauses             int      `json:"pauses"`
	LeaderPauses       int      `json:"leader_pauses"`
	Isolations         int      `json:"isolations"`
	Splits             int      `json:"splits"`
	MajorityLosses     int      `json:"majority_losses"`
	FaultErrors        int      `json:"fault_command_errors"`
	LogLength          uint64   `json:"final_log_length"`
	AcksChecked        int      `json:"acks_checked"`
	LostWrites         int      `json:"lost_acknowledged_writes"`
	ExtraEntries       uint64   `json:"extra_log_entries_from_retries"`
	AppliedTwice       int      `json:"requests_applied_twice"`
	VerifyFailures     int      `json:"verify_failures"`
	PendingOps         int      `json:"pending_operations"`
	PortMismatches     int      `json:"docker_port_mismatches"`
	Windows            int      `json:"windows"`
	WindowsOK          int      `json:"windows_linearizable"`
	WindowsUnknown     int      `json:"windows_inconclusive"`
	WindowsIllegal     int      `json:"windows_not_linearizable"`
	LargestWindow      int      `json:"largest_window_operations"`
	FullChecked        bool     `json:"full_history_checked"`
	FullResult         string   `json:"full_history_result,omitempty"`
	FailoverSamples    int      `json:"failover_samples"`
	FailoverFailed     int      `json:"failover_without_success"`
	FailoverP50ms      float64  `json:"failover_p50_ms"`
	FailoverP90ms      float64  `json:"failover_p90_ms"`
	FailoverP99ms      float64  `json:"failover_p99_ms"`
	FailoverMaxms      float64  `json:"failover_max_ms"`
	KillCmdP50ms       float64  `json:"docker_kill_command_p50_ms"`
	FailoverAllMs      []int64  `json:"failover_all_ms"`
	FirstTerm          uint64   `json:"first_term"`
	FinalHighestTerm   uint64   `json:"final_highest_term"`
	MaxTermSeen        uint64   `json:"max_term_seen"`
	LeaderTermsSeen    int      `json:"leader_terms_seen"`
	LeaderTermsInLog   int      `json:"leader_terms_in_log"`
	SnapshotsTaken     int      `json:"snapshots_taken"`
	SnapshotsInstalled int      `json:"snapshots_installed"`
	InstallFailures    int      `json:"snapshot_transfer_failures"`
	SnapshotIndexes    []uint64 `json:"final_snapshot_index_per_node"`
	Problems           []string `json:"problems"`
	LinearizableText   string   `json:"linearizability"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func summarize(seed uint64, dur time.Duration, workers []*worker, st *stats, fl *faultLog, fo *failoverProbe, tw *termWatcher, res *result, ws []windowOps) summary {
	s := summary{Seed: seed, DurationSeconds: dur.Seconds()}
	for _, w := range workers {
		for _, o := range w.ops {
			if o.ret == lincheck.Pending {
				continue
			}
			s.Operations++
			if o.kind == lincheck.Append {
				s.AppendsAcked++
			} else {
				s.Reads++
			}
		}
	}
	fl.mu.Lock()
	s.Kills, s.LeaderKills, s.Pauses, s.LeaderPauses = fl.kills, fl.leaderKills, fl.pauses, fl.leaderPauses
	s.Isolations, s.Splits, s.MajorityLosses, s.FaultErrors = fl.isolations, fl.splits, fl.majorityLosses, fl.failures
	fl.mu.Unlock()
	s.LogLength, s.AcksChecked, s.LostWrites = res.logLength, res.acksChecked, res.lostWrites
	s.ExtraEntries, s.AppliedTwice, s.VerifyFailures, s.PendingOps = res.extraEntries, res.appliedTwice, res.verifyFailures, res.pendingOps
	s.PortMismatches = res.portMismatches
	s.Windows, s.WindowsOK, s.WindowsUnknown, s.WindowsIllegal = res.windows, res.windowsOK, res.windowsUnknown, res.windowsIllegal
	for _, w := range ws {
		s.LargestWindow = max(s.LargestWindow, len(w.ops))
	}
	s.FullChecked = res.fullChecked
	if res.fullChecked {
		s.FullResult = string(res.fullResult)
	}
	fo.mu.Lock()
	s.FailoverSamples, s.FailoverFailed = len(fo.samples), fo.failed
	s.FailoverP50ms, s.FailoverP99ms = ms(percentile(fo.samples, 50)), ms(percentile(fo.samples, 99))
	s.FailoverP90ms = ms(percentile(fo.samples, 90))
	s.FailoverMaxms = ms(percentile(fo.samples, 100))
	s.KillCmdP50ms = ms(percentile(fo.cmdTook, 50))
	for _, d := range fo.samples {
		s.FailoverAllMs = append(s.FailoverAllMs, d.Milliseconds())
	}
	fo.mu.Unlock()
	s.FirstTerm, s.MaxTermSeen, s.LeaderTermsSeen = tw.snapshot()
	s.FinalHighestTerm, s.LeaderTermsInLog = res.finalTerm, len(res.logTerms)
	s.SnapshotsTaken, s.SnapshotsInstalled, s.InstallFailures = res.snapshotsTaken, res.snapshotsInstalled, res.installFailures
	s.SnapshotIndexes = res.snapshotIndexes
	s.Problems = res.problems
	switch {
	case res.windowsIllegal > 0 || (res.fullChecked && res.fullResult == porcupine.Illegal):
		s.LinearizableText = "NOT linearizable"
	case res.windows == 0:
		s.LinearizableText = "not checked"
	case res.windowsUnknown > 0:
		s.LinearizableText = "inconclusive"
	default:
		s.LinearizableText = "linearizable"
	}
	return s
}

func (s summary) text() string {
	var b strings.Builder
	row := func(k string, v any) { fmt.Fprintf(&b, "  %-34s %v\n", k, v) }
	fmt.Fprintf(&b, "\nchaos run summary (seed %d)\n", s.Seed)
	row("duration", time.Duration(s.DurationSeconds*float64(time.Second)).Round(time.Second))
	row("operations completed", s.Operations)
	row("appends acknowledged", s.AppendsAcked)
	row("reads", s.Reads)
	row("kills (SIGKILL)", fmt.Sprintf("%d (%d leader, %d other)", s.Kills, s.LeaderKills, s.Kills-s.LeaderKills))
	row("pauses", fmt.Sprintf("%d (%d leader)", s.Pauses, s.LeaderPauses))
	row("partitions", fmt.Sprintf("%d (%d isolations, %d splits)", s.Isolations+s.Splits, s.Isolations, s.Splits))
	row("majority-loss episodes", s.MajorityLosses)
	row("fault commands that failed", s.FaultErrors)
	row("final log length", s.LogLength)
	row("acknowledged appends checked", s.AcksChecked)
	row("lost acknowledged writes", s.LostWrites)
	row("requests applied twice", s.AppliedTwice)
	row("extra entries from racing retries", fmt.Sprintf("%d (marked duplicate, never applied)", s.ExtraEntries))
	row("verify failures", s.VerifyFailures)
	row("snapshots taken / installed", fmt.Sprintf("%d / %d (%d transfers failed)", s.SnapshotsTaken, s.SnapshotsInstalled, s.InstallFailures))
	row("Raft log starts after (per node)", s.SnapshotIndexes)
	row("operations left pending", s.PendingOps)
	row("docker port answered as another node", s.PortMismatches)
	row("history windows", fmt.Sprintf("%d (%d ok, %d inconclusive, %d illegal; largest %d operations)", s.Windows, s.WindowsOK, s.WindowsUnknown, s.WindowsIllegal, s.LargestWindow))
	if s.FullChecked {
		row("whole history in one piece", s.FullResult)
	}
	row("linearizability", s.LinearizableText)
	row("failover samples", fmt.Sprintf("%d (%d without a successful append)", s.FailoverSamples, s.FailoverFailed))
	if s.FailoverSamples > 0 {
		row("failover p50 / p90 / p99 / max", fmt.Sprintf("%.0f / %.0f / %.0f / %.0f ms", s.FailoverP50ms, s.FailoverP90ms, s.FailoverP99ms, s.FailoverMaxms))
		row("  of which docker kill took (p50)", fmt.Sprintf("%.0f ms", s.KillCmdP50ms))
	}
	row("term at first poll / highest at end", fmt.Sprintf("%d / %d (highest seen during the run: %d)", s.FirstTerm, s.FinalHighestTerm, s.MaxTermSeen))
	row("terms that had a leader", fmt.Sprintf("%d in the final log, %d seen by polling every 100 ms", s.LeaderTermsInLog, s.LeaderTermsSeen))
	if len(s.Problems) > 0 {
		fmt.Fprintln(&b, "  problems:")
		for _, p := range s.Problems {
			fmt.Fprintf(&b, "    - %s\n", p)
		}
	}
	return b.String()
}
