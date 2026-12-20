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
- Linearizable reads (ReadIndex), and a check of every simulated client history
  with [Porcupine](https://github.com/anishathalye/porcupine).
- The `raft` and `sim` packages use only the standard library. The networked node adds gRPC and protobuf, and nothing else.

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

Clusters of 3 and 5 nodes run for 30 virtual seconds of chaos with three clients
appending and reading throughout, then the faults stop and the cluster must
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

One more check runs after each run rather than after each step: Porcupine
verifies that the client history is linearizable (see below).

The checkers have their own tests (`sim/invariants_test.go`): each stays quiet on
a legal history and fires on a hand-built illegal one.

## Linearizable reads

A read served from the leader's own state is wrong whenever that leader has been
replaced without knowing it. A leader cut off from the others hears nothing, so
it keeps believing it leads, while a new leader elsewhere commits writes that
the old one never sees. A client that reads from the old leader after one of
those writes was acknowledged gets old data back.

`node.ReadIndex(ctx)` is the dissertation's section 6.4 answer. On a leader it
works like this:

1. The read waits until the leader has committed an entry of its own term (the
   no-op every new leader appends does it). Until then the leader's commit
   index can lag behind writes the previous leader already acknowledged, so it
   is not a safe read point.
2. The leader records its commit index as the read index.
3. It sends a heartbeat round and waits for a quorum to answer. A quorum
   answering in this term means no other leader can have been elected since the
   round began, because the new leader would need a vote from one of those
   nodes. The round number travels in `Message.ReadRound` and the follower echoes
   it, so an answer to an older heartbeat cannot confirm a newer read.
4. The leader reports `ReadState{Index, Ctx}` in `Ready.ReadStates`. The host
   serves the read once it has applied through `Index`.

Reads that arrive while a round is in flight wait and share the next one, so a
burst costs two rounds, not one per read. A follower returns `ErrNotLeader`;
there is no forwarding yet. A leader that loses leadership drops its pending
reads without a report, and the host fails them itself.

The only change to the wire type is `Message.ReadRound uint64`, set on `MsgApp`
and echoed on `MsgAppResp`. It is zero on ordinary heartbeats.

## Checking the client history

The simulated clients sit outside the cluster and reach any node directly, so a
client can still talk to a leader the rest of the cluster has replaced. Each
client runs one operation at a time, `Append(payload)` or `Read()`, with 1-6 ms
of latency each way and a timeout of 1-2 seconds.

- An Append is answered once its entry is applied on the node that took it. A
  Read is answered after ReadIndex confirms and the node has applied through the
  read index; it returns the committed prefix as a length and a head digest.
- A node that refuses (not the leader, or down) had no effect. The client tries
  another node, and the attempt is not in the history.
- A timeout is ambiguous. The Append may be applied now, later, or never. The
  history records it as invoked and never returned, and the client retries on a
  different node as a new attempt with a new command id, so one logical write can
  end up in the log twice.

The history is checked against a sequential model of the log. State is the list
of commands applied; Append adds one; Read must return exactly that state. The
model compares a digest chained over command ids, not the Raft head hash, because
the Raft hash covers the term and index of each entry and the model cannot know
those for an Append whose answer never arrived. The Raft hash chain is checked by
its own invariant.

Details that affect what the check means:

- Call and return times are simulator event numbers, not milliseconds. Several
  events share a millisecond, and Porcupine treats equal timestamps as
  concurrent, which would hide a stale read that began in the same millisecond
  as an acknowledgement.
- A pending Append that was never applied on any node is dropped from the
  history before checking. Porcupine may leave a pending operation out anyway,
  so the verdict is unchanged, and it matters for speed: each pending
  operation stays concurrent with every later one. A read that saw a command no
  Append accounts for is still reported.
- The time limit is 10 seconds a history. A timeout is reported as inconclusive,
  not as a pass. The sweep fails if more than 0.1% of checks are inconclusive.
- On a violation the sweep prints the seed and writes Porcupine's HTML
  visualization to a temp file.

## Running it

```sh
go test ./...                                   # unit tests + a 100-seed sweep
go test -race ./...

go test ./sim -run TestSeeds -seeds=2000 -v     # 2000 seeds per cluster size
go test ./sim -run TestSeeds -seeds=10000 -seed-start=100000 -nodes=5 -v
go test ./sim -run TestSeeds -seeds=2000 -lin-every=0     # invariants only, no Porcupine
```

`-lin-every=N` checks linearizability on every Nth seed (default 1, every seed)
and `-lin-timeout` sets the per-history limit.

When a seed breaks an invariant the sweep prints the violation, the last events,
and the command to replay it:

```sh
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v -trace-out=trace.txt   # full trace
```

`scripts/mutation-check.sh` plants nine known mistakes, one at a time, into a
throwaway copy of the code and checks that the tests notice.

## Running a cluster

Three nodes on one machine, one terminal each. `--peers` lists every member
with the address its peers use; each node serves peer traffic on its own entry
and the client API on `--client-addr`.

```sh
go build -o bin/ ./cmd/...

bin/chainlogd --id 1 --client-addr 127.0.0.1:8001 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/chainlogd --id 2 --client-addr 127.0.0.1:8002 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/chainlogd --id 3 --client-addr 127.0.0.1:8003 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Then, from a fourth terminal (`--nodes` defaults to these three addresses):

```sh
bin/chainlog append "deploy v1.4 approved"   # index 2 term 1 hash 176df886...
bin/chainlog read                            # length 3 head a18d900e...
bin/chainlog status                          # one line per node: role, term, commit, head
bin/chainlog verify                          # re-hashes each node's log; names the first bad index
```

`append` and `read` try the nodes in order until the leader answers. Kill the
leader with Ctrl-C and the next `append` succeeds against the new one after
within a second or so (median 0.66 s, measured below); restart it and it catches up from the leader.

`--data-dir` is accepted but ignored until the write-ahead log is merged. For
now a restarted process starts from an empty log, so restarting two of three
nodes loses data. `--tick`, `--election-ticks` and `--heartbeat-ticks` set the
timing; the defaults are 10 ms, 30 and 3, so an election timeout is 300 to 600
ms.

The same stack runs in-process in `integration/`:

```sh
go test -race ./integration/                                      # 100 appends, kill the leader, rejoin
CHAINLOG_MEASURE=1 go test -run TestMeasure -v -count=1 ./integration/   # the numbers below
```

### Measured numbers

From one run on a 12-core Apple Silicon laptop (darwin/arm64, Go 1.27.5), three
nodes in one process on loopback, in-memory storage, no `-race`. Treat them as
this machine's numbers, not a benchmark: there is no disk in the path and the
clients share the CPUs with the nodes.

| Measurement | Result |
| --- | --- |
| Failover, leader stopped to first successful append, 30 runs | p50 659 ms, p99 1.80 s (see below), min 278 ms |
| Append, 1 client, 128-byte payload, 5 s | 2,361 per second, latency p50 0.29 ms, p99 2.6 ms |
| Append, 16 clients, 128-byte payload, 5 s | 2,593 per second, latency p50 4.8 ms, p99 24 ms |

Failover is bounded below by the election timeout (300 to 600 ms with the
default settings). Timeouts are whole ticks, so two followers draw the same one
about once in thirty elections and split the vote; the next round then costs
another full timeout, which is where the 1.8 s tail comes from. With 30 runs the
p99 is the single slowest run.

Sixteen clients barely beat one. A profile shows the time in socket writes
inside gRPC, not in the node loop: the raft core sends an AppendEntries per
proposal, so concurrent clients multiply messages instead of sharing them.
Coalescing proposals into one message per peer would need a change in `raft`.

## Results

Measured on a 12-core Apple Silicon laptop, every fault on, all invariants
checked after every step, and Porcupine checking the client history of every
seed:

| Sweep | Seeds | Porcupine | Wall time |
| --- | --- | --- | --- |
| 3 nodes, seeds 1-2000 | 2,000 | 0 illegal, 0 inconclusive | 4.3 s |
| 5 nodes, seeds 1-2000 | 2,000 | 0 illegal, 0 inconclusive | 9.2 s |
| 3 nodes, seeds 100000-109999 | 10,000 | 0 illegal, 1 inconclusive | 23 s |
| 5 nodes, seeds 100000-109999 | 10,000 | 0 illegal, 0 inconclusive | 41 s |

All 24,000 runs passed every invariant. Porcupine checked 24,000 histories,
about 10.8 million client operations, and found no violation. One check (seed
101055, 3 nodes, 318 operations, 21 pending appends) hit the 10 second limit and
is inconclusive. Histories average 418 operations with 3 nodes (longest 872) and
478 with 5 nodes (longest 895), of which about 9 and 10 are appends the client
never saw return. A check takes under 3 ms on average.

The runs together covered about 610 million simulated events and 283 million
messages (14 million dropped at random, 52 million cut by partitions, 10 million
sent to a crashed node), with 446,000 injected partitions, 557,000 node crashes
and 444,000 leader elections. Clients made 14 million append attempts; 6.0
million commands were applied, and every acknowledged one was found on every
node after healing.

A green run only means something if the simulator can go red. So
`scripts/mutation-check.sh` plants known mistakes and checks which suites notice
(1,000 seeds per cluster size). The sweep runs twice, once with the continuous
invariants only and once with Porcupine added:

| Planted bug | Table tests | Sweep, invariants only | Sweep, with Porcupine |
| --- | --- | --- | --- |
| Quorum is one vote too small | caught | caught (seed 1, Election Safety) | caught (same) |
| Vote granted without the log up-to-date check | caught | caught (seed 1, Leader Completeness) | caught (same) |
| `votedFor` not persisted | caught | caught (seed 20, Election Safety) | caught (same) |
| Follower truncates on every AppendEntries | caught | caught (seed 1, committed index overwritten) | caught (same) |
| Follower commits `LeaderCommit` instead of `min(LeaderCommit, last new entry)` | caught | caught (seed 2, panic) | caught (same) |
| New leader appends no no-op | caught | caught (seed 84, liveness) | caught (same) |
| Commit counts entries from older terms (Figure 8) | caught | survived | survived |
| Stale rejections move `nextIndex` | caught | survived | survived |
| Leader serves reads without the quorum confirmation | caught | survived | caught (seed 4, 3 nodes) |

The last row is what Porcupine adds. With the quorum round skipped, a leader in
a minority partition answers reads from its own stale state. Every Raft
invariant still holds, because nothing about the log is wrong; only the answers
are. 266 of 1,000 histories with 3 nodes and 200 of 1,000 with 5 nodes are not
linearizable, and the first is seed 4 (3 nodes).

Two mutants survive both sweeps and are caught only by table tests. The Figure 8
hazard needs an exact log that the sweep's new leaders mask by appending their
no-op first, and stale rejections cost speed, not safety. The table tests are the
primary defence for those rules, and the sweep is the primary defence for the
interleavings. The no-op mutant survived the sweep before the clients were
rewritten and is now caught as a liveness failure (seed 84). I did not
investigate why the old clients missed it.

[BUGS.md](BUGS.md) lists what the simulator found while this was built: one bug in
the simulator's own bootstrap, and one weakness in its fault model that the
mutation check exposed. No bug in the Raft core, including ReadIndex, has been
found by the sweep or by Porcupine.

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
  node.go       Step / Tick / Propose / ReadIndex / Ready; election, replication, commit rule
  log.go        in-memory log with the hash chain, conflict detection, unstable suffix
  chain.go      hash function, NewEntry, Verify
  types.go      Entry, Message, HardState, ReadState, Ready
sim/     the simulator
  cluster.go    virtual clock event loop, hosts the nodes, persists, sends, applies
  faults.go     chaos schedule, crash/restart, healing, final checks
  client.go     simulated clients, client requests, the history
  linearize.go  the sequential model of the log and the Porcupine check
  network.go    link faults; queue.go event queue; rand.go seeded PRNG; trace.go
  invariants.go the checkers
wal/     the on-disk store
  doc.go        format, durability and recovery rules
  log.go        Open, Save, Close, segment rotation
  replay.go     replay and the torn-write vs corruption decision
  record.go     record encoding and CRC; sync*.go fsync per platform
node/    runtime around one raft.Node: event loop, Storage interface, audit-log state machine
transport/  gRPC peer streams, client API server, generated code in pb/
proto/   chainlog.proto; `make proto` regenerates transport/pb
internal/daemon  wires a node, its sender and its two gRPC servers together
cmd/chainlogd    the node binary
cmd/chainlog     the client
integration/     three real nodes over gRPC: replication, failover, measurements
scripts/mutation-check.sh
```

## Scope

In: Leader election, log replication, the commit rule, persistence of term,
vote and log, the conflict-index optimisation, the hash chain, ReadIndex reads,
the simulator with its clients and checkers, and Porcupine on the client history.

Out for now:

- Snapshots and log compaction. The whole log is kept and replayed after a
  restart. The log is indexed without an offset today; snapshots will add one.
- Reads on followers, or forwarding them to the leader.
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
- A write-ahead log with CRC checksums and fsync, replacing the in-memory disk.
  The node already takes storage through its `Storage` interface, and the
  simulator can then inject torn and partial writes.
- [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking
  of the client history.
- ReadIndex linearizable reads.
- A five-node Docker Compose test that `kill -9`s nodes.
