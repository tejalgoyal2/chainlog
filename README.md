# chainlog

A Raft-replicated, tamper-evident, append-only audit log in Go, written from
scratch and tested by deterministic simulation.

- Raft from the paper (Ongaro & Ousterhout, extended version, Figure 2):
  leader election, log replication, the current-term commit rule, persistent
  state, and the conflict-index optimisation for fast log backtracking.
- A hash-chained log. Each entry stores `prevHash`, and
  `hash = SHA-256(prevHash || term || index || payload)`. Followers refuse
  entries whose chain does not verify, a node refuses to restart on a log that
  does not verify, and `raft.Verify` returns the first index where a log stops
  verifying.
- Deterministic simulation testing, the approach used by FoundationDB and
  TigerBeetle. One seed fixes every fault and every scheduling decision, and any
  failure replays exactly.
- Standard library only. No dependencies.

## Why a deterministic core

Distributed-systems bugs depend on the order of events: a message that arrives a
few milliseconds late, a node that crashes right after it votes. Tests that use
real goroutines, sockets and clocks hit those orders by luck, and when they fail
they rarely fail the same way twice.

So the `raft` package owns nothing non-deterministic. It has no goroutines, no
clock, no network, no disk and no random source. It is a state machine with three
inputs and one output:

```go
node.Tick()             // time passed
node.Step(msg)          // a message arrived
node.Propose(cmd)       // a client submitted a command
rd := node.Ready()      // what to persist, send and apply
```

Randomised election timeouts take their randomness from an injected `Rand`. The
host persists `rd.HardState` and `rd.Entries`, sends `rd.Messages`, then applies
`rd.CommittedEntries`. The design resembles etcd/raft's, but no code is taken
from it or from any other implementation.

Because every input is an explicit call, a *simulator* can play the part of the
network, the clock, the disk and the clients. The `sim` package does that with a
single seeded PRNG and a virtual clock: time is a number that jumps to the next
event in a queue, so a run of thirty virtual seconds takes a few milliseconds and
can never flake. The same seed gives a byte-identical event trace, which
`TestDeterministicTrace` checks by running seeds twice and comparing the full
traces. `TestGoldenTraces` pins the trace hashes of two seeds, so a leak of
platform behaviour (map iteration order, scheduling) into a run would fail CI.

## What the simulator does to the cluster

Clusters of 3 and 5 nodes run for 30 virtual seconds of chaos with clients
submitting commands throughout, then the faults stop and the cluster must
converge.

| Fault | How |
| --- | --- |
| Message drop, duplication | per-message probabilities that change during the run |
| Delay and reordering | independent random latency per message, plus occasional 50-400 ms spikes |
| Network partitions | symmetric splits, single-node isolation |
| Asymmetric partitions | one-way link cuts, nodes that can talk but not listen or the reverse |
| Crash and restart | the node loses everything not persisted, then reboots from its persisted term, vote and log |
| Targeted crashes | right after a node grants a vote, right after a leader accepts a command, and on the current leader |
| Clock skew | each node's tick period differs by up to 10% |

## Invariants checked continuously

After every step, in `sim/invariants.go`:

| Invariant | Check |
| --- | --- |
| Election Safety | at most one leader per term |
| Log Matching | equal (index, term) implies identical prefixes; incremental check on every append, full entry-by-entry comparison every 128 events |
| Leader Completeness | a leader of term T holds every entry committed in a term before T, checked at election and at every later commit |
| State Machine Safety | no two nodes apply different entries at one index, including after restarts replay the log |
| Hash-chain validity | every node's persisted log verifies, checked on each change |
| No lost acknowledged writes | after healing, every command that was acknowledged as committed is applied on every node |
| Liveness after heal | the cluster elects a leader and all nodes converge within 30 virtual seconds |

The checkers have their own tests (`sim/invariants_test.go`): each stays quiet on
a legal history and fires on a hand-built illegal one.

## Running it

```sh
go test ./...                                   # unit tests + a 100-seed sweep
go test -race ./...

go test ./sim -run TestSeeds -seeds=2000 -v     # 2000 seeds per cluster size
go test ./sim -run TestSeeds -seeds=10000 -seed-start=100000 -nodes=5 -v
```

When a seed breaks an invariant the sweep prints the violation, the last events,
and the command to replay it:

```sh
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v -trace-out=trace.txt   # full trace
```

`scripts/mutation-check.sh` plants eight known Raft mistakes, one at a time, into
a throwaway copy of the code and checks that the tests notice.

## Results

Measured on a 12-core Apple Silicon laptop, every fault on, all invariants
checked after every step:

| Sweep | Seeds | Result | Wall time |
| --- | --- | --- | --- |
| 3 nodes, seeds 1-2000 | 2,000 | 0 failures | 4.7 s |
| 5 nodes, seeds 1-2000 | 2,000 | 0 failures | 10.4 s |
| 3 nodes, seeds 100000-109999 | 10,000 | 0 failures | 21 s |
| 5 nodes, seeds 100000-109999 | 10,000 | 0 failures | 55 s |

The 24,000 runs together covered about 500 million simulated events and 257
million messages (13 million dropped at random, 49 million cut by partitions, 10
million sent to a crashed node), with 447,000 injected partitions, 617,000 node
crashes and 466,000 leader elections. Clients had 7.2 million commands
acknowledged as committed, and every one of them was found on every node after
healing.

A green run only means something if the simulator can go red. So
`scripts/mutation-check.sh` plants known Raft mistakes and checks which suites
notice (1,000 seeds per cluster size):

| Planted bug | Table tests | Seed sweep |
| --- | --- | --- |
| Quorum is one vote too small | caught | caught (seed 1, Election Safety) |
| Vote granted without the log up-to-date check | caught | caught (seed 1, Leader Completeness) |
| `votedFor` not persisted | caught | caught (seed 541, Election Safety) |
| Follower truncates on every AppendEntries | caught | caught (seed 1, committed index overwritten) |
| Follower commits `LeaderCommit` instead of `min(LeaderCommit, last new entry)` | caught | caught (seed 1) |
| Commit counts entries from older terms (Figure 8) | caught | survived |
| New leader appends no no-op | caught | survived |
| Stale rejections move `nextIndex` | caught | survived |

The three the sweep misses are not safety bugs the sweep should see in this
setup. A new leader appends its no-op before it replicates anything, which masks
the Figure 8 hazard, so only a table test that sets up the exact log catches it.
The other two cost liveness or speed rather than safety, and clients keep
submitting until after the heal. The table tests are the primary defence for
those rules, and the sweep is the primary defence for the interleavings.

[BUGS.md](BUGS.md) lists what the simulator found while this was built: one bug in
the simulator's own bootstrap, and one weakness in its fault model that the
mutation check exposed. No bug in the Raft core has been found by the sweep.

## Storage

Package `wal` keeps one node's hard state and log on disk. `wal.Open(dir)`
replays the files and returns a `raft.Restored`; `Save(hs, ents)` takes what
`raft.Ready` carries (truncate the log to `ents[0].Index-1`, append `ents`, store
`hs`) and returns only once it is durable.

The directory holds numbered segment files, 64 MB each by default. A segment is
a run of records:

```
[length uint32][crc32c uint32][type uint8][payload]
```

There are three record types: an entry (index, term, prevHash, hash, data), a hard
state (term, vote) and a truncate (keep entries up to this index). The CRC covers
the length, type and payload. Truncation is a record, not a rewrite, so it works
the same inside a segment and across segments, and a written file never changes.
The cost is that nothing is reclaimed until snapshots exist.

Durability rules:

- Save fsyncs the segment before returning. On macOS that is `F_FULLFSYNC`,
  because plain fsync does not flush the drive's write cache there. On Linux it
  is fsync.
- A new segment is created only after the previous one is fsynced, and the
  directory is fsynced after each creation.
- After any write or fsync error the Log refuses further Saves. A failed fsync
  can leave dirty pages the kernel then reports as clean, so retrying proves
  nothing.

Recovery rules in `Open`:

- A cut-short or CRC-failing final record of the last segment is a torn write.
  It is truncated away and logged. Save had not returned for it.
- A bad record anywhere else is corruption. Open fails and names the segment
  and offset.
- After replay the hash chain goes through `raft.Verify`. Records that are
  well-formed but edited (with the CRC recomputed) fail Open with the first bad
  index.
- A failed Open does not modify the files.

One case looks like a torn write and is treated as one: a bit flip in the last
record's length field that makes it run past the end of the file.

The tests cut the last segment at every byte of the final Save (append,
hard state, truncate plus append, and the first record of a new segment), and
flip every bit of a middle record, of the last record of a closed segment and of
the tail record. They edit an entry with a valid CRC, and compare 60 seeded
random Save/reopen sequences with an in-memory model.

Save latency with fsync on, measured on the 12-core Apple M4 Pro laptop (macOS,
internal SSD, `F_FULLFSYNC`), 1,000 Saves per row:

| Entries per Save | Payload | Entries/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | 128 B | 249 | 3.94 ms | 5.86 ms |
| 1 | 1 KB | 244 | 3.93 ms | 7.97 ms |
| 64 | 128 B | 15,396 | 3.94 ms | 6.52 ms |
| 64 | 1 KB | 15,796 | 3.91 ms | 7.78 ms |

One flush costs about 4 ms whatever the size, so throughput comes from batching:
64 entries in one Save is 64 times the entries per second of 64 Saves of one.
Reproduce with `go test ./wal -run xxx -bench Save -benchtime 1000x`.

## Layout

```
raft/    the deterministic core
  node.go       Step / Tick / Propose / Ready; election, replication, commit rule
  log.go        in-memory log with the hash chain, conflict detection, unstable suffix
  chain.go      hash function, NewEntry, Verify
  types.go      Entry, Message, HardState, Ready
sim/     the simulator
  cluster.go    virtual clock event loop, hosts the nodes, persists, sends, applies
  faults.go     clients, chaos schedule, crash/restart, healing, final checks
  network.go    link faults; queue.go event queue; rand.go seeded PRNG; trace.go
  invariants.go the checkers
wal/     the on-disk store
  doc.go        format, durability and recovery rules
  log.go        Open, Save, Close, segment rotation
  replay.go     replay and the torn-write vs corruption decision
  record.go     record encoding and CRC; sync*.go fsync per platform
scripts/mutation-check.sh
```

## Scope

In: Leader election, log replication, the commit rule, persistence of term,
vote and log, the conflict-index optimisation, the hash chain, the simulator and
its checkers.

Out for now:

- Snapshots and log compaction. The whole log is kept and replayed after a
  restart. The log is indexed without an offset today; snapshots will add one.
- Membership changes. The peer set is fixed at start.
- Pre-vote and leader leases. A node coming back from a partition with an
  inflated term can force a healthy leader to step down. This costs availability,
  not safety, and the sweep exercises it constantly.
- A real disk in the simulator. Its "disk" is a slice that survives crashes; package
  `wal` is tested on its own and is not yet wired in.

Limits of the hash chain: It detects edits, reordering and a spliced
entry, and the first index it reports is the first record that is provably
inconsistent. If an attacker edits an entry and recomputes its hash, the break
shows at the next entry. Cutting entries off the *end* of a log cannot be seen
from the log alone; that needs the head hash anchored somewhere else (a
checkpoint, another service), which is a phase 2 item.

## Phase 2

- Wiring the write-ahead log into the node runtime, and having the simulator
  inject torn and partial writes through it.
- A gRPC transport and real multi-process nodes behind the same `Ready` loop.
- [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking
  of the client history.
- ReadIndex linearizable reads.
- A five-node Docker Compose test that `kill -9`s nodes.
