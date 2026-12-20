# chainlog

A Raft-replicated, tamper-evident, append-only audit log in Go, written from
scratch and tested by deterministic simulation. Three real nodes talk gRPC,
write a checksummed write-ahead log with fsync, and survive losing the leader.

- Raft from the paper (Ongaro & Ousterhout, extended version, Figure 2):
  leader election, log replication, the current-term commit rule, persistent
  state, and the conflict-index optimisation for fast log backtracking.
- A hash-chained log. Each entry stores `prevHash`, and
  `hash = SHA-256(prevHash || term || index || payload)`. Followers refuse
  entries whose chain does not verify, a node refuses to restart on a log that
  does not verify, and `raft.Verify` returns the first index where a log stops
  verifying.
- Linearizable reads with ReadIndex, and idempotent appends, so a client that
  times out can retry without writing twice.
- A segmented write-ahead log with CRC-32C records, full fsync, torn-tail
  recovery and a hash-chain check on open.
- Deterministic simulation testing, the approach used by FoundationDB and
  TigerBeetle. One seed fixes every fault and every scheduling decision, and any
  failure replays exactly. Every simulated client history is checked with
  [Porcupine](https://github.com/anishathalye/porcupine).
- Dependencies: the `raft` package uses only the standard library. `sim` adds
  Porcupine. The networked node adds gRPC and protobuf, and the tests add
  goleak. Nothing else.

The sections below follow the code from the inside out: the core, the disk, the
reads, the node that runs it, how to run a cluster, how it is tested, and what
it measured. The last sections list what is missing.

## The deterministic core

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

`Propose` only appends to the leader's log. It does not send. The next `Ready`
carries one AppendEntries per peer for everything proposed since the last one,
cut at `MaxEntriesPerMsg`. A host that proposes many queued client requests
before taking a `Ready` therefore pays one disk write and one message per peer
for all of them. That is the whole batching mechanism in the core, and the
node's loop (below) is what feeds it.

Because every input is an explicit call, a simulator can play the part of the
network, the clock, the disk and the clients. The `sim` package does that with a
single seeded PRNG and a virtual clock: time is a number that jumps to the next
event in a queue, so a run of thirty virtual seconds takes a few milliseconds and
can never flake. The same seed gives a byte-identical event trace, which
`TestDeterministicTrace` checks by running seeds twice and comparing the full
traces. `TestGoldenTraces` pins the trace hashes of two seeds, so a leak of
platform behaviour (map iteration order, scheduling) into a run would fail CI.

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
- The directory is locked, so two processes cannot open the same log.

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

Save latency with fsync on, 1,000 Saves per row, measured on 2026-12-20 on an
Apple M4 Pro laptop (macOS, internal SSD, `F_FULLFSYNC`):

| Entries per Save | Payload | Entries/s | p50 | p99 |
| --- | --- | --- | --- | --- |
| 1 | 128 B | 264 | 3.90 ms | 4.73 ms |
| 1 | 1 KB | 260 | 3.90 ms | 4.83 ms |
| 64 | 128 B | 16,210 | 3.90 ms | 4.94 ms |
| 64 | 1 KB | 16,369 | 3.83 ms | 4.89 ms |

One flush costs about 4 ms whatever the size, so throughput comes from batching:
64 entries in one Save is 64 times the entries per second of 64 Saves of one.
Reproduce with `go test ./wal -run xxx -bench Save -benchtime 1000x`.

The simulator's "disk" is still a slice that survives crashes. `wal` is tested
on its own and through the integration tests, not inside the simulator.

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
there is no forwarding. No log entry is written for a read.

The core has one gap by design: a leader that loses leadership drops its
pending reads without a report. The host must fail them, or they wait for the
client's timeout. The node does this as a rule in `failReads` (`node/reads.go`):
a read lives only in the term it was issued in, and after every `Ready` any read
still waiting on a node that is no longer leader, or is leader of a later term,
fails with a not-leader error that names the leader. A read whose leadership
check has passed but whose index is not yet applied is failed too if the node
steps down first, rather than reasoning about whether it would still be safe.
Reads whose caller has gone away are dropped in the same pass, which bounds the
table on a leader that is cut off and never steps down.
`TestReadFailsWhenLeaderIsDeposed` partitions a leader, starts a read on it,
waits for a new leader, heals, and checks the read fails within a second of the
heal. With `failReads` removed the test fails on the client's timeout.

The only change to the wire type is `Message.ReadRound uint64`, set on `MsgApp`
and echoed on `MsgAppResp`. It is zero on ordinary heartbeats. In the protobuf it
is `read_round = 20`, and `transport/convert_test.go` checks that every field of
a message survives the round trip.

## The node and the transport

Package `node` runs one `raft.Node` as a real process component. One goroutine
owns the raft node and the state machine, so neither needs a lock. Everything
else reaches it through channels: ticks from a real ticker, peer messages from
`Step`, client appends from a proposal queue, and reads, status and verify as
closures run inside the loop. After each batch of inputs the loop follows the
`Ready` contract in order: save the hard state and entries and wait for the
disk, send messages, apply committed entries, answer the clients waiting on
them. A node never sends a message before the entries it covers are saved.

Batching. Client appends go onto a queue that holds up to 256. After one input
wakes the loop it takes every queued proposal, up to 256, before it asks raft for
a `Ready`. While the loop is inside a disk write, more clients queue up, so under
load each write and each AppendEntries carries many entries. The cap matches
`MaxEntriesPerMsg`, so a full batch is one message per peer. An entry may carry
at most 64 KiB, which keeps the largest message near 16 MiB, under the 32 MiB the
gRPC servers accept.

The state machine (`node/auditlog.go`) is the applied prefix of the log. Raft
no-ops stay in it, because they occupy an index and sit in the hash chain.

`transport` carries two gRPC services. Peers keep one client-streaming call open
to each other node and push messages down it. Each peer has a bounded queue and
a goroutine, so a slow or dead peer drops its own messages (Raft treats that as
loss and retransmits) and cannot slow the loop or the other peers. The client
service has Append, Read, Status and Verify. A node that is not the leader
answers `FAILED_PRECONDITION` and puts the leader's id, when it knows it, in a
`chainlog-leader` trailer. The `chainlog` command follows that hint when
`--nodes` gives ids, so it goes to the leader without a lap over the nodes.
Generated code is in `transport/pb`; `make proto` regenerates it with pinned
plugins.

### Idempotent appends

A timed-out Append may still commit, so a client that retries can write the
same event twice. Each Append request carries a client id and a sequence number.
They sit in a 17-byte header at the front of the entry payload (`node/payload.go`),
so they are in the log, in the hash chain, and on every replica.

The state machine keeps the latest sequence number per client, and where that
request landed. A client has one request in flight, numbers its requests 1, 2,
3, and reuses a number when it retries. When an entry is applied:

- a new sequence number takes effect and becomes the client's latest;
- the same number as the latest is a duplicate: the client is answered with the
  original entry's index, term and hash, and `Duplicate` is set;
- an older number is stale and fails with `ALREADY_EXISTS`.

Duplicates are decided at apply time from log order, so every replica decides
the same way, and a node that replays its log after a restart rebuilds the same
session table with no extra stored state. A retry that arrives after the
original was applied is answered from the table without proposing anything, so
the log does not grow. That is the common case: a timeout, then a retry some
milliseconds later.

What this does not do. A retry that races its original, arriving before the
original is applied, is proposed again. This happens, for example, when a
restarted node has not yet re-applied its log, or when the retry reaches a new
leader that holds the original but has not committed it. The raft log keeps
whatever was proposed, so both entries are in it. The second is marked when
applied: it counts in `Status.Duplicates`, the client is answered with the first
entry, and it is never applied as a second request. For an audit log I think
that is the honest behaviour, since the log records what was proposed and the
hash chain must stay intact, but it means a reader of the raw log has to skip
entries whose (client, seq) was already seen.

The cleaner design is to refuse the duplicate before it enters the log. A
leader can only do that for requests it has seen, and a new leader may hold an
original it has not applied, so closing the hole fully needs the session check
inside the commit path, which is a larger change than this phase. Two smaller
limits: the session table has no expiry, so it grows with the number of client
ids; and client id 0 means no session, with no protection.

## Running a three-node cluster with the WAL

Three nodes on one machine, one terminal each. `--peers` lists every member
with the address its peers use; each node serves peer traffic on its own entry
and the client API on `--client-addr`. `--data-dir` is the node's WAL
directory, created if needed. Without it a node keeps state in memory and logs a
warning.

```sh
go build -o bin/ ./cmd/...

bin/chainlogd --id 1 --client-addr 127.0.0.1:8001 --data-dir data/1 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/chainlogd --id 2 --client-addr 127.0.0.1:8002 --data-dir data/2 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/chainlogd --id 3 --client-addr 127.0.0.1:8003 --data-dir data/3 --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Then, from a fourth terminal (`--nodes` defaults to these three, with ids):

```sh
bin/chainlog append "deploy v1.4 approved"   # index 2 term 1 hash 49690508...
bin/chainlog read                            # length 3 head 91e3dfe4...
bin/chainlog status                          # one line per node: role, term, commit, duplicates, head
bin/chainlog verify                          # re-hashes each node's log; names the first bad index
```

`append` and `read` start at the node `--nodes` lists first, follow its
not-leader hint, and retry on a timeout or a lost write for up to three laps.
`append` uses a fresh random client id with sequence number 1 for the whole
run, so those retries cannot add a second entry.

Kill a node with `kill -9` and start it again with the same `--data-dir`: it
reopens its log, rejoins and catches up. I did this by hand on 2026-12-20 with
three processes: appended two entries, killed node 1 (the leader), appended
through node 3 (a follower, which pointed at the new leader), restarted node 1
from its directory, and `status` showed all three nodes at the same head with
`verify` clean on each. `--tick`, `--election-ticks` and `--heartbeat-ticks` set
the timing; the defaults are 10 ms, 30 and 3, so an election timeout is 300 to
600 ms.

## Testing

### What the simulator does to the cluster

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
| Held-back proposals | 30% of appends wait a few milliseconds before the node takes a `Ready`, so proposals that arrive meanwhile share one batch |

The last row exists because the core batches proposals. Without it the
simulator took a `Ready` after every request and never ran the batched path.
The sweep report counts "leader saves of 2+ entries": 50,274 across the sweeps
below.

### Invariants checked continuously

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

### Checking the client history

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
  end up in the log twice. The simulated clients do not use sessions; the
  idempotency tests in `node` and `integration` cover that behaviour.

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

### Running the tests

```sh
go build ./... && go vet ./... && go test -race ./...   # everything, with a 100-seed sweep

go test ./sim -run TestSeeds -seeds=2000 -v     # 2000 seeds per cluster size
go test ./sim -run TestSeeds -seeds=10000 -seed-start=100000 -nodes=5 -v
go test ./sim -run TestSeeds -seeds=2000 -lin-every=0     # invariants only, no Porcupine
```

`-lin-every=N` checks linearizability on every Nth seed (default 1, every seed)
and `-lin-timeout` sets the per-history limit. When a seed breaks an invariant
the sweep prints the violation, the last events, and the command to replay it:

```sh
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v
go test ./sim -run TestReplay -seed=1234 -nodes=5 -v -trace-out=trace.txt   # full trace
```

The integration tests start three real nodes in one process over gRPC on
loopback, each with a WAL in a temporary directory:

- `TestReplicationAndFailover`: 100 appends reach every node with identical
  hashes, the leader dies, a new one takes writes, the old one rejoins.
- `TestRestartFromDisk`: 200 appends, stop all three nodes, compare their logs
  on disk, start them again, check the first 201 entries are unchanged on every
  node, append, stop again and compare once more.
- `TestRetriedAppendDoesNotDuplicate`: a repeated (client, seq) returns the
  original index, before and after a full restart, and the log does not grow.
- `TestReadOverGRPC`: the leader's read covers the last acknowledged write, and
  a follower refuses and names the leader.

### Results

Sweeps run on 2026-12-20 on a 12-core Apple M4 Pro laptop, every fault on, all
invariants checked after every step, and Porcupine checking the client history
of every seed:

| Sweep | Seeds | Porcupine | Wall time |
| --- | --- | --- | --- |
| 3 nodes, seeds 1-2000 | 2,000 | 0 illegal, 0 inconclusive | 3.5 s |
| 5 nodes, seeds 1-2000 | 2,000 | 0 illegal, 0 inconclusive | 8.2 s |
| 3 nodes, seeds 100000-109999 | 10,000 | 0 illegal, 1 inconclusive | 22 s |
| 5 nodes, seeds 100000-109999 | 10,000 | 0 illegal, 1 inconclusive | 40 s |

All 24,000 runs passed every invariant. Porcupine checked 24,000 histories,
about 10.7 million client operations, and found no violation. Two checks hit the
10 second limit and are inconclusive: seed 105904 with 3 nodes (461 operations,
12 pending appends) and seed 102435 with 5 nodes (500 operations, 16 pending
appends). Histories average about 414 operations with 3 nodes and 477 with 5.

The runs together covered about 611 million simulated events and 281 million
messages (13.7 million dropped at random, 51.5 million cut by partitions, 9.9
million sent to a crashed node), with 445,502 injected partitions, 556,695 node
crashes and 442,525 leader elections. Clients made 13.9 million append attempts;
6.0 million commands were applied, and every acknowledged one was found on every
node after healing.

A green run only means something if the simulator can go red. So
`scripts/mutation-check.sh` plants known mistakes into a throwaway copy of the
code and checks which suites notice (1,000 seeds per cluster size, run on
2026-12-20). The sweep runs twice, once with the continuous invariants only and
once with Porcupine added:

| Planted bug | Table tests | Sweep, invariants only | Sweep, with Porcupine |
| --- | --- | --- | --- |
| Quorum is one vote too small | caught | caught (seed 1, Election Safety) | caught (same) |
| Vote granted without the log up-to-date check | caught | caught (seed 1, Leader Completeness) | caught (same) |
| `votedFor` not persisted | caught | caught (seed 192, Election Safety) | caught (same) |
| Follower truncates on every AppendEntries | caught | caught (seed 1, committed index overwritten) | caught (same) |
| Follower commits `LeaderCommit` instead of `min(LeaderCommit, last new entry)` | caught | caught (seed 1, panic) | caught (same) |
| New leader appends no no-op | caught | caught (seed 79, liveness) | caught (same) |
| Commit counts entries from older terms (Figure 8) | caught | survived | survived |
| Stale rejections move `nextIndex` | caught | survived | survived |
| Leader serves reads without the quorum confirmation | caught | survived | caught (seed 3, 3 nodes) |

The last row is what Porcupine adds. With the quorum round skipped, a leader in
a minority partition answers reads from its own stale state. Every Raft
invariant still holds, because nothing about the log is wrong; only the answers
are.

Two mutants survive both sweeps and are caught only by table tests. The Figure 8
hazard needs an exact log that the sweep's new leaders mask by appending their
no-op first, and stale rejections cost speed, not safety. The table tests are the
primary defence for those rules, and the sweep is the primary defence for the
interleavings. None of the nine mutants touches the batching change, so the
sweep's coverage of it comes from the held-back proposals and the invariants,
not from a planted bug that I watched it catch.

[BUGS.md](BUGS.md) lists what the simulator found while this was built: one bug in
the simulator's own bootstrap, and one weakness in its fault model that the
mutation check exposed. No bug in the Raft core, including ReadIndex and the
batching change, has been found by the sweep or by Porcupine.

`go build ./... && go vet ./... && go test -race ./...` passes: `integration`,
`node`, `raft`, `sim`, `transport` and `wal` all report ok.

## Measured results

All numbers below are from this Mac (Apple M4 Pro, 12 cores, macOS, Go 1.27.5,
darwin/arm64), measured on 2026-12-20 with `go test` and no `-race`. They are
loopback numbers from one process: the three nodes, their clients and the
gRPC stack share the CPUs, and all three nodes write their WAL with
`F_FULLFSYNC` to the same SSD. Treat them as this machine's numbers, not a
benchmark.

Reproduce with:

```sh
CHAINLOG_MEASURE=1 go test -run TestMeasure -v -count=1 ./integration/
```

Appends use a 128-byte payload, 5 seconds per row, three nodes with the WAL on
and fsync on. "Before" is the commit that wired in the WAL and ReadIndex, with
proposals handled one at a time and a broadcast per proposal. "After" is the
final code. The after run's entries are 17 bytes longer because of the session
header.

| Clients | Before: appends/s | Before p50 / p99 | After: appends/s | After p50 / p99 |
| --- | --- | --- | --- | --- |
| 1 | 105 | 9.0 ms / 13.1 ms | 102 | 9.1 ms / 13.1 ms |
| 16 | 292 | 55.2 ms / 95.5 ms | 376 | 43.8 ms / 61.6 ms |
| 64 | 463 | 133.8 ms / 237.4 ms | 1,250 | 54.0 ms / 69.9 ms |

Failover, from stopping the leader to the first successful append, 30 runs each:

| | p50 | p99 | min |
| --- | --- | --- | --- |
| Before | 749 ms | 1.77 s | 320 ms |
| After | 805 ms | 2.07 s | 311 ms |

What these show:

- One client sees no change. Its latency, about 9 ms, is close to two 4 ms
  fsyncs in series, the leader's and then a follower's, and there is nothing to
  batch.
- With 64 clients throughput is 2.7 times higher and p99 latency is 3.4 times
  lower, because requests that queue behind one disk write share the next one.
- With 16 clients the gain is small (292 to 376 per second). Latency rises from
  9 ms to 44 ms going from 1 client to 16, and I did not profile why. My guess
  is that the loop is blocked in a disk write for most of each cycle, so a
  follower's acknowledgement waits for the loop to come free, and the three
  nodes' fsyncs contend on one SSD. Treat that as a guess.
- Failover is bounded below by the election timeout (300 to 600 ms with the
  default settings) and the batching change does not touch it. The two runs
  differ by what I take to be run-to-run noise. Timeouts are whole ticks, so two
  followers draw the same one now and then and split the vote; the next round
  costs another full timeout, which is where the p99 tail comes from. With 30
  runs the p99 is the single slowest run.
- None of this says what a real deployment would do: its nodes would have
  separate disks and a network between them.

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
node/    runtime around one raft.Node
  node.go       the event loop, the Ready contract, proposal batching
  client.go     AppendOnce, Read, Status, Verify
  reads.go      ReadIndex bookkeeping and the step-down rule
  auditlog.go   the state machine and the session table
  payload.go    the entry header with client id and sequence number
  storage.go    the Storage interface and an in-memory implementation
transport/  gRPC peer streams, client API server, generated code in pb/
proto/   chainlog.proto; `make proto` regenerates transport/pb
internal/daemon  wires a node, its sender and its two gRPC servers together
cmd/chainlogd    the node binary
cmd/chainlog     the client
integration/     three real nodes over gRPC with a WAL: replication, failover, restart, retries, measurements
scripts/mutation-check.sh
```

## Scope

In: leader election, log replication, the commit rule, persistence of term,
vote and log on a write-ahead log, the conflict-index optimisation, the hash
chain, ReadIndex reads, idempotent appends, batching, gRPC peers and clients,
the simulator with its clients and checkers, and Porcupine on the client
history.

Out for now:

- Snapshots and log compaction. The whole log is kept and replayed after a
  restart. The log is indexed without an offset today; snapshots will add one.
- Reads on followers, or forwarding them to the leader.
- Membership changes. The peer set is fixed at start.
- Pre-vote and leader leases. A node coming back from a partition with an
  inflated term can force a healthy leader to step down. This costs availability,
  not safety, and the sweep exercises it constantly. In the hand run above the
  term reached 4 after one leader kill and one restart.
- Session expiry for idempotent appends, and removing the duplicate entries a
  racing retry leaves in the log (see above).
- Torn and partial writes injected through the WAL inside the simulator.
- TLS or any authentication on the gRPC ports.

Limits of the hash chain: it detects edits, reordering and a spliced
entry, and the first index it reports is the first record that is provably
inconsistent. If an attacker edits an entry and recomputes its hash, the break
shows at the next entry. Cutting entries off the end of a log cannot be seen
from the log alone; that needs the head hash anchored somewhere else (a
checkpoint, another service).

## What is next

A five-node Docker Compose test that `kill -9`s nodes while a client appends,
and checks the survivors agree.
