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
vote and log, the conflict-index optimisation, the hash chain, the simulator and
its checkers.

Out for now:

- Snapshots and log compaction. The whole log is kept and replayed after a
  restart. The log is indexed without an offset today; snapshots will add one.
- Membership changes. The peer set is fixed at start.
- Pre-vote and leader leases. A node coming back from a partition with an
  inflated term can force a healthy leader to step down. This costs availability,
  not safety, and the sweep exercises it constantly.
- A real disk. The simulator's "disk" is a slice that survives crashes.

Limits of the hash chain: It detects edits, reordering and a spliced
entry, and the first index it reports is the first record that is provably
inconsistent. If an attacker edits an entry and recomputes its hash, the break
shows at the next entry. Cutting entries off the *end* of a log cannot be seen
from the log alone; that needs the head hash anchored somewhere else (a
checkpoint, another service), which is a phase 2 item.

## Phase 2

- A write-ahead log with CRC checksums and fsync, replacing the in-memory disk.
  The node already takes storage through its `Storage` interface, and the
  simulator can then inject torn and partial writes.
- [Porcupine](https://github.com/anishathalye/porcupine) linearizability checking
  of the client history.
- ReadIndex linearizable reads.
- A five-node Docker Compose test that `kill -9`s nodes.
