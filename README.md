# chainlog

A Raft-replicated, tamper-evident, append-only audit log in Go, written from
scratch and tested by deterministic simulation. Three real nodes talk gRPC,
write a checksummed write-ahead log with fsync, and survive losing the leader.

- Raft from the paper (Ongaro & Ousterhout, extended version, Figure 2):
  leader election, log replication, the current-term commit rule, persistent
  state, the conflict-index optimisation for fast log backtracking, and
  snapshots with log compaction (section 7).
- A hash-chained log. Each entry stores `prevHash`, and
  `hash = SHA-256(prevHash || term || index || payload)`. Followers refuse
  entries whose chain does not verify, a node refuses to restart on a log that
  does not verify, and `raft.Verify` returns the first index where a log stops
  verifying.
- Linearizable reads with ReadIndex, and idempotent appends, so a client that
  times out can retry without writing twice.
- A segmented write-ahead log with CRC-32C records, full fsync, torn-tail
  recovery and a hash-chain check on open.
- An audit store that keeps every applied entry for good, so the Raft log and
  the write-ahead log can be compacted behind it without losing one. A
  follower that fell behind a compaction catches up by fetching only the
  entries it lacks from the leader's store, and checks that they chain onto its
  own before it accepts them.
- Deterministic simulation testing, the approach used by FoundationDB and
  TigerBeetle. One seed fixes every fault and every scheduling decision, and any
  failure replays exactly. Every simulated client history is checked with
  [Porcupine](https://github.com/anishathalye/porcupine).
- A fault test on real processes: five `chainlogd` containers in Docker,
  killed with SIGKILL, paused and partitioned while clients write and read, then
  checked for lost acknowledged writes, divergence, double application and
  linearizability. It found two bugs in how nodes find each other
  ([BUGS.md](BUGS.md)).
- Dependencies: the `raft` package uses only the standard library. `sim` adds
  Porcupine. The networked node adds gRPC and protobuf, and the tests add
  goleak. Nothing else.

The sections below follow the code from the inside out: the core, the disk, the
reads, the node that runs it, how to run a cluster, how it is tested (in
simulation and on real processes), and what it measured. The last sections list
what is missing.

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

### Flow control

A leader has at most one batch of entries outstanding to each follower. While it
waits for the answer, new proposals stay in its log, and the next batch carries
all of them. Heartbeats go out at their usual interval and carry the commit
index and the ReadIndex round, but no entries; each sits right after the last
entry the follower is known to hold, so the follower accepts it whether or not
the batch has arrived. Only a success answer that covers the batch releases it,
so the answer to a heartbeat, or a second copy of an older answer, starts
nothing. A rejection moves `nextIndex` back and resends at once. A batch still
unanswered after two heartbeat intervals (60 ms in `chainlogd`) is taken for
lost and sent again at the next chance. A new leader starts with nothing
outstanding. Snapshot offers are not limited this way: they are small, and the
node ignores one while it is already fetching.

### Pre-vote and CheckQuorum

Two options on `raft.Config`, both on in `chainlogd` (`--pre-vote` and
`--check-quorum`, default true) and both off unless a host sets them. They
exist for one failure: a node that is cut off from the cluster keeps timing
out, keeps raising its term, and on rejoining forces the healthy leader to step
down because its term is higher. That costs availability, not safety.

Pre-vote (Raft dissertation, section 9.6). When a node's election timer fires it
does not touch its term. It becomes a pre-candidate and asks every peer for a
`PreVote` for term+1, carrying its last log index and term. A peer says yes only
if that term is newer than its own, the asker's log is at least as up to date
as its own, and it has not heard from a leader within the minimum election
timeout (a leader counts as having heard from itself). Answering changes
nothing in the peer: not its term, not its vote, not its election timer, and
nothing is written to disk. A yes carries the term that was asked about and is
never adopted; a no carries the peer's own term, which the pre-candidate adopts
if it is newer. Only when a majority, itself included, has said yes does the
node do what a candidate always did: raise its term, vote for itself and send
`RequestVote`. A node that cannot reach a majority stays a pre-candidate at the
term it had when it was cut off.

CheckQuorum has two halves. A leader remembers the tick at which each peer last
answered it, and at every tick steps down to follower, in the same term, if
fewer than a majority counting itself have answered within `ElectionTick` ticks
(the minimum election timeout, 300 ms in `chainlogd`). A new leader counts the
voters that elected it as having just answered. The other half is for votes: a
node that heard from a leader within `ElectionTick` ticks, and a leader, ignore
a `RequestVote` for a higher term, with no reply and no change of term. Pre-vote
already makes a node refuse in that situation; this half covers a cluster that
runs without pre-vote, and a candidate that got through pre-vote and then lost
the race with a leader that appeared in between. This core has no leadership
transfer, so nothing needs to override the second half.

A node does not stop answering `AppendEntries` from a leader whose term is
older than its own. It replies with its term, so that a stale leader steps
down. That rule was already there, and pre-vote and CheckQuorum need it: a node
whose term really is ahead can only rejoin if the leader catches up to it.

Because every input is an explicit call, a simulator can play the part of the
network, the clock, the disk and the clients. The `sim` package does that with a
single seeded PRNG and a virtual clock: time is a number that jumps to the next
event in a queue, so a run of thirty virtual seconds takes a few milliseconds and
can never flake. The same seed gives a byte-identical event trace, which
`TestDeterministicTrace` checks by running seeds twice and comparing the full
traces. `TestGoldenTraces` pins the trace hashes of one seed at 3 and 5 nodes,
with pre-vote and CheckQuorum off and on and with compaction off and on, so a
leak of platform behaviour (map iteration order, scheduling) into a run would
fail CI.

### Snapshots and the log offset

The core separates the Raft log from the state machine. The Raft log is there to
replicate. Once an entry is applied the host keeps it in its audit store (see
Storage), and the core may forget it. For an audit log the entries are the
point, so compaction never loses one: it only stops the Raft log and the
write-ahead log from holding every entry a second time and growing for ever.

A `raft.Snapshot` is `{Index, Term, Hash, Meta}`: the last entry the log no
longer holds, and bytes the host wants to travel with it (the node puts its
session table there). The log has an offset. `ents[0]` is a sentinel for the
entry at the snapshot's index, carrying only its term and hash, and
`ents[i-offset]` is index `i`. With offset 0 it is the sentinel that always stood
for index 0, so a log that was never compacted is laid out as before. The
sentinel is what keeps the log-matching check and the hash chain working across
the boundary: an AppendEntries whose previous entry is the snapshot's last one
is matched against the sentinel's term and hash, and the first entry after it
chains from the sentinel's hash.

The host calls `Compact(index, meta)` once the entries up to `index` are durable
in its store. `index` cannot pass the applied index, and the core drops
everything up to and including it. `Restored` carries the snapshot and the log
after it, and `Applied`, how far the host's store already is; a restarted node
delivers only the entries after that.

When a leader's `next` for a follower falls to or below the offset, the entries
it would send are gone, and it sends `MsgSnap` with its snapshot instead. The
message carries metadata only. The core does no I/O and cannot move entries, so
they travel outside it: the follower's host fetches the range its store lacks
from the leader's store, checks that the first entry chains from its own last
hash and that the range ends in the snapshot's hash, makes it durable, and only
then steps the `MsgSnap` into the core. The core's side is three cases
(`handleSnap`):

- The snapshot is not ahead of the commit index. Nothing is installed, and the
  reply says how far the node is, so the leader resumes after it. A stale or
  duplicated snapshot cannot move a node backwards.
- The log already holds the snapshot's last entry with the same hash. The
  commit index moves there and the log stays (section 7 of the paper).
- Otherwise the log is thrown away and starts after the snapshot, and
  `Ready.Snapshot` tells the host to record it before it sends the reply.

A held entry with the snapshot's index and term but another hash is refused as a
chain fault, like any other: honest nodes cannot produce one. An AppendEntries
that starts below the follower's offset, from a leader that is behind on how far
the follower compacted, is trimmed to the sentinel after checking that the entry
at the offset matches. The conflict hints stop at the boundary: the term hint
never names an index below the first one held, and a leader that gets a hint
below its own offset sends a snapshot.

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

There are four record types: an entry (index, term, prevHash, hash, data), a hard
state (term, vote), a truncate (keep entries up to this index) and a snapshot
(index, term, hash, meta). The CRC covers the length, type and payload.
Truncation is a record, not a rewrite, so it works the same inside a segment and
across segments, and a written file never changes. The segments are reclaimed a
whole file at a time, when a snapshot makes them unnecessary (below).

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
- After replay the hash chain goes through `raft.VerifyFrom`, starting at the
  snapshot's hash. Records that are well-formed but edited (with the CRC
  recomputed) fail Open with the first bad index.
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

The simulator's "disk" is still slices that survive crashes. `wal` and `store`
are tested on their own and through the integration tests, not inside the
simulator.

### The audit store and compaction

Package `store` is the audit store: every applied entry, in index order, in
append-only segment files named by their first index (64 MB each), with the
WAL's record framing and CRC. Nothing in it is ever deleted. `Open` checks every
CRC and the whole hash chain, cuts a torn final record, and fails with the first
bad index if the chain does not verify. It remembers the file offset of every
256th entry, so `Read` starts close to any index; `Read` serves the `Entries`
call, `Verify`, and the transfer of a snapshot, and is safe while the node
appends. A node writes entries to the store as it applies them and forces them
to disk only when it is about to record a snapshot. Between snapshots the WAL
still holds every entry the store might lose.

The order in which a node compacts is the point. Every `--snapshot-every`
applied entries (10,000 by default) the node picks a checkpoint: its applied
index and its session table at that moment. When the applied index is that many
entries past the checkpoint, the node

1. syncs the store, so every entry up to the checkpoint is on disk there;
2. tells the core to compact to the checkpoint (`Compact`);
3. has the WAL write a snapshot record and the hard state again, fsync, and
   delete the segments that hold no entry above the checkpoint, oldest first
   and never the active one. The hard state is written again because the
   segment that held it may be one of those.

The log therefore keeps between N and 2N entries past the snapshot, and a
follower less than N behind still gets entries, not a snapshot. A log whose
oldest segments are gone starts at whatever the oldest remaining one holds; replay
accepts that start and then insists that the snapshot record it reads puts the
log's start at the snapshot's index, so a segment lost by any other means is an
error, not a skip. The files still hold up to a segment of entries below the
snapshot, and entries that were truncated away, so the WAL on disk is somewhat
larger than the log in memory.

Restart. The node opens the store (checking the chain), opens the WAL (the
snapshot and the log after it), rebuilds the session table by reading the store
once, and starts applied at the store's last index. The store is the state
machine, so entries in it are never applied twice. One case needs care: a crash
in the middle of a snapshot transfer can leave the store ahead of the log, with
committed entries fetched and the WAL not yet told. Those entries are committed,
so the store's last entry becomes the snapshot and the log after it is empty.
The reverse, a store shorter than the WAL's snapshot, or a snapshot that is not
the entry the store holds at that index, cannot come from a crash, and the node
refuses to start.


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

The state machine (`node/auditlog.go`) is the applied prefix of the log, kept in
the audit store (see Storage) with the session table on top. Raft no-ops stay in
it, because they occupy an index and sit in the hash chain. It holds nothing in
memory but the session table, so the log can be far longer than RAM.

Snapshots. After applying a batch the loop runs the compaction rule from Storage.
A node that a leader says needs a snapshot (`MsgSnap`) does not hand the message
to raft at once. If its store is shorter than the snapshot's index, it starts a
transfer in a goroutine of its own: one at a time, calling `Fetch` on the node
that sent the snapshot for the range from its store's length plus one to the
snapshot's index. Each batch that arrives goes back to the loop, which appends
it to the store; an entry that is already there must be identical, the first new
one must chain from the store's last hash, and a batch that does not is refused
with an error and counted in `Status.InstallErrors`, with nothing overwritten.
When the range is complete the loop checks that it ends in the snapshot's hash,
syncs the store, and only then steps the `MsgSnap` into raft. The leader repeats
the snapshot with every heartbeat until the node answers, so a transfer that
failed or was dropped starts again from where the store has got to. When raft
installs the snapshot the node compares the session table in its metadata with
the one it built from the fetched entries, records the snapshot in the WAL, and
tells the clients that were waiting on indexes below it to retry; a session
makes that safe.

`transport` carries two gRPC services. Peers keep one client-streaming call open
to each other node and push messages down it. Each peer has a bounded queue and
a goroutine, so a slow or dead peer drops its own messages (Raft treats that as
loss and retransmits) and cannot slow the loop or the other peers. The client
service has Append, Read, Status, Verify and Entries (the applied entries from
an index, which a checker uses to compare the nodes' logs). Entries and Verify
read the audit store, so they cover the whole log however much of it the Raft log
has compacted. The peer service also has `Fetch`, a server-streaming call that
sends a range of the store in responses of about a megabyte; a snapshot transfer
uses it, on a connection of its own so that a large transfer does not queue
behind Raft messages. A node that is not the leader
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
the same way, and a node that restarts rebuilds the same session table from its
store with no extra stored state. A snapshot carries the table too, as a
cross-check: a node that installs one compares it with the table it built from
the entries it fetched. A retry that arrives after the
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
directory, created if needed, and its `audit` subdirectory is the audit store.
Without it a node keeps state in memory and logs a warning. `--snapshot-every`
(default 10000) sets how many applied entries pass between compactions; 0
never compacts.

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
600 ms. `--pre-vote` and `--check-quorum` (both default true; see the core
above) switch the two election options; every node of a cluster should use the
same values. A node listens on its own `--peers` entry; if that is a name whose
address can change, `--peer-listen 0.0.0.0:7000` binds every address instead
(BUGS.md, bug 3).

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
| Crash and restart | the node loses everything not persisted, then reboots from its persisted term, vote, snapshot, log and audit store |
| Compaction | every node compacts its log every 8 applied entries (`-snap-every`), keeping the entries in a store that survives crashes |
| Snapshot transfer | a node that fell behind a compaction is offered a snapshot and pulls the missing entries from the sender's store in chunks of 4. Requests and chunks go through the same drop, duplicate, delay, reorder and partition model as messages, and a chunk addressed to an older incarnation of a node is ignored |
| Crash during an install | a node is crashed within a few milliseconds of storing a chunk, and between its last chunk and raft hearing of it; the restart finds the store ahead of the log |
| Targeted crashes | right after a node grants a vote, right after a leader accepts a command, right after a node stores a snapshot chunk, and on the current leader |
| Clock skew | each node's tick period differs by up to 10% |
| Held-back proposals | 30% of appends wait a few milliseconds before the node takes a `Ready`, so proposals that arrive meanwhile share one batch |

The last row exists because the core batches proposals. Without it the
simulator took a `Ready` after every request and never ran the batched path.
The sweep report counts "leader saves of 2+ entries": 96,715 across the sweeps
below.

A run also counts, for each node, the entries delivered to it in AppendEntries
and the entries it had to write.
`TestReturningFollowerIsSentEachEntryOnce` turns every fault off, stops one node
for 18 virtual seconds, and fails if any node is delivered more than 1.1 times
what it writes. It passes with the two numbers equal; with the leader as it was
before flow control, followers were delivered about three times what they wrote.

Every sweep runs under two settings of the core: pre-vote and CheckQuorum both
off, and both on, which is what `chainlogd` runs. `-modes` takes `off`,
`prevote`, `checkquorum` and `on`, and defaults to `off,on`. Two counters in the
run statistics are measurements, not invariants. A campaign is a node becoming
a candidate, which raises its term. A needless step-down is a leader that
stopped leading while the links to it and from it were open to a majority of the
cluster and no node led in a newer term; it counts healthy leaders pushed out,
and it does not look at message drops or delays, so a leader that lost
its majority to drops can be counted.

### Invariants checked continuously

After every step, in `sim/invariants.go`:

| Invariant | Check |
| --- | --- |
| Election Safety | at most one leader per term |
| Log Matching | equal (index, term) implies identical prefixes; incremental check on every append, full entry-by-entry comparison every 128 events |
| Leader Completeness | a leader of term T holds every entry committed in a term before T, checked at election and at every later commit |
| State Machine Safety | no two nodes apply different entries at one index, including after restarts replay the log |
| Hash-chain validity | every node's persisted log verifies, checked on each change |
| Audit store hash-chain validity | every node's store verifies end to end, every 128 events and on every restart |
| Snapshots and logs agree with the committed history | a snapshot names the entry the cluster committed at its index, checked when it is taken, when it is installed and every 128 events; the entries a compaction drops from the log equal the store's; the logical log rebuilt from the store and the log after the snapshot equals the one the node had before it crashed; a node that is handed an index its store already holds sees the same entry |
| Snapshot transfer joins the receiver's chain | fetched entries chain onto the receiver's store and end in the snapshot's hash; a break is a violation, because the sender's store is committed history |
| Snapshot meta matches the state it describes | when a node installs a snapshot, or restarts, the state described by its meta equals the state its store replays to |
| Applied index never goes backwards across a restart | a restarted node resumes at least as far as it had applied before the crash |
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
model (package `lincheck`, shared with the real-process driver) compares a digest chained over command ids, not the Raft head hash, because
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

go test ./sim -run TestSeeds -seeds=2000 -v     # 2000 seeds per cluster size, pre-vote and CheckQuorum off and on
go test ./sim -run TestSeeds -seeds=2000 -modes=on -v    # one setting: off, prevote, checkquorum or on
go test ./sim -run TestCompareModes -compare -seeds=10000 -seed-start=100000 -modes=off,prevote,checkquorum,on -v
go test ./sim -run TestSeeds -seeds=10000 -seed-start=100000 -nodes=5 -v
go test ./sim -run TestSeeds -seeds=2000 -lin-every=0     # invariants only, no Porcupine
go test ./sim -run TestSeeds -seeds=2000 -snap-every=0    # compaction off; the default is every 8 applied entries
```

`-lin-every=N` checks linearizability on every Nth seed (default 1, every seed)
and `-lin-timeout` sets the per-history limit. When a seed breaks an invariant
the sweep prints the violation, the last events, and the command to replay it:

```sh
go test ./sim -run TestReplay -seed=1234 -nodes=5 -modes=on -v
go test ./sim -run TestReplay -seed=1234 -nodes=5 -modes=on -v -trace-out=trace.txt   # full trace
```

The core's table tests cover the log offset arithmetic, terms and hashes at and
below the boundary, `Compact`, restarting from a snapshot, conflict hints across
the boundary, a leader that switches to a snapshot when `next` falls below its
first index, a follower that refuses a stale snapshot, and one that gets a
snapshot for entries it already holds. `wal`, `store` and `node` have their own:
snapshot records and segment deletion, a store that is torn, corrupted or edited
with a fixed-up CRC, and in `node` a lagging follower installing a snapshot,
restarts after compaction, and `recoverState` on a log that does not reach the
store.

The integration tests start three real nodes in one process over gRPC on
loopback, each with a WAL and an audit store in a temporary directory:

- `TestReplicationAndFailover`: 100 appends reach every node with identical
  hashes, the leader dies, a new one takes writes, the old one rejoins.
- `TestRestartFromDisk`: 200 appends, stop all three nodes, compare their logs
  on disk, start them again, check the first 201 entries are unchanged on every
  node, append, stop again and compare once more.
- `TestRetriedAppendDoesNotDuplicate`: a repeated (client, seq) returns the
  original index, before and after a full restart, and the log does not grow.
- `TestSnapshotsOverGRPC`: compaction every 20 entries, a node stopped while 300
  are written, then restarted. It must catch up through a snapshot and report
  one installed and no transfer errors; every node must serve the same 300
  entries through `Entries`; and a restart of the whole cluster must resume from
  the stores.
- `TestReadOverGRPC`: the leader's read covers the last acknowledged write, and
  a follower refuses and names the leader.

### Results

Sweeps run on 2026-12-21 on a 12-core Apple M4 Pro laptop, every fault on
including compaction every 8 applied entries (`-snap-every=8`, the default),
all invariants checked after every step, and Porcupine checking the client
history of every seed:

| Sweep | Pre-vote and CheckQuorum | Seeds | Porcupine | Wall time |
| --- | --- | --- | --- | --- |
| 3 nodes, seeds 1-2000 | off | 2,000 | 0 illegal, 1 inconclusive | 13.2 s |
| 3 nodes, seeds 1-2000 | on | 2,000 | 0 illegal, 0 inconclusive | 4.4 s |
| 5 nodes, seeds 1-2000 | off | 2,000 | 0 illegal, 0 inconclusive | 10.3 s |
| 5 nodes, seeds 1-2000 | on | 2,000 | 0 illegal, 0 inconclusive | 10.7 s |
| 3 nodes, seeds 100000-109999 | off | 10,000 | 0 illegal, 4 inconclusive | 35.6 s |
| 3 nodes, seeds 100000-109999 | on | 10,000 | 0 illegal, 0 inconclusive | 19.1 s |
| 5 nodes, seeds 100000-109999 | off | 10,000 | 0 illegal, 2 inconclusive | 51.3 s |
| 5 nodes, seeds 100000-109999 | on | 10,000 | 0 illegal, 0 inconclusive | 49.3 s |

All 48,000 runs (24,000 per setting) passed every invariant, including the
snapshot invariants. Porcupine checked 48,000 histories and found no violation.
Seven checks hit the 10 second limit and are inconclusive, all with the options
off: seeds 1441, 103910, 105667, 106350 and 108960 with 3 nodes, and 103081 and
105238 with 5. Histories average 385 to 412 operations with 3 nodes and 432 to
475 with 5.

The same sweep with compaction off (`-snap-every=0`) is what CI runs at 500
seeds next to the default one; on the same day it passed with 0 inconclusive.

Flow control makes the simulated cluster slower to get through its faults. A
lost batch or a lost answer now holds that follower up until the two heartbeat
intervals pass, where before the next proposal or heartbeat sent the entries
again. Over seeds 200000-204999 with compaction off, clients had 4.7% to 5.7%
fewer commands acknowledged than with the leader as it was before. The
simulator drops up to 30% of messages; a gRPC stream loses messages only when it
breaks or its queue is full.

With the options off the runs covered about 565 million simulated events and 234
million messages (11.1 million dropped at random, 46.0 million cut by
partitions, 9.8 million sent to a crashed node), with 446,574 injected
partitions, 580,608 node crashes and 437,333 leader elections. Clients sent 13.4
million commands and 5.5 million were acknowledged; every acknowledged one was
found on every node after healing. With them on: about 582 million events and
234 million messages (11.4 million dropped, 38.2 million cut by partitions, 9.8
million sent to a crashed node), 445,957 partitions, 495,687 crashes and 403,840
leader elections, 14.8 million commands sent and 5.9 million acknowledged. The
seeds are the same, but faults aimed at the leader or at a node that just voted
land on different nodes once the two runs diverge, so the counts differ.

Compaction was exercised in nearly every run. With the options off the nodes
took 2.20 million snapshots, followers installed 104,005 of them, 2.07 million
chunks of the store moved between nodes, and a node crashed in the middle of an
install 46,573 times. With them on: 2.35 million snapshots, 122,418 installs,
2.39 million chunks and 47,249 crashes mid-install. `TestSnapshotsAreExercised`
fails if a short sweep stops taking and installing snapshots, so the numbers
cannot quietly go to zero.

A green run only means something if the simulator can go red. So
`scripts/mutation-check.sh` plants known mistakes into a throwaway copy of the
code and checks which suites notice (500 seeds per cluster size, the setting CI
uses, run on 2026-12-21). The sweep runs three times: once with the continuous
invariants only, once with Porcupine added, and once with compaction off, because
with it on a follower never falls far enough behind for the replication path to
see a long catch-up. Each runs under pre-vote and CheckQuorum off and on:

| Planted bug | Table tests | Sweep, invariants only | Sweep, with Porcupine | Sweep, compaction off |
| --- | --- | --- | --- | --- |
| Quorum is one vote too small | caught | caught (seed 1, Election Safety) | caught (same) | caught (same) |
| Vote granted without the log up-to-date check | caught | caught (seed 1, Leader Completeness) | caught (same) | caught (same) |
| `votedFor` not persisted | caught | caught (seed 327, Election Safety) | caught (same) | caught (seed 224) |
| Follower truncates on every AppendEntries | caught | caught (seed 1, committed index overwritten) | caught (same) | caught (same) |
| Follower commits `LeaderCommit` instead of `min(LeaderCommit, last new entry)` | caught | caught (seed 1, log slice past the end) | caught (same) | caught (same) |
| New leader appends no no-op | caught | caught (seed 146, liveness) | caught (same) | caught (seed 190) |
| Commit counts entries from older terms (Figure 8) | caught | survived | survived | survived |
| Stale rejections move `nextIndex` | caught | survived | survived | survived |
| Leader serves reads without the quorum confirmation | caught | survived | caught (seed 2, 3 nodes) | survived |
| Pre-vote raises the receiver's term | caught | caught (seed 1, liveness) | caught (same) | caught (same) |
| Pre-vote ignores whether the candidate's log is up to date | caught | survived | survived | survived |
| Pre-vote granted although a leader was heard from lately | caught | survived | survived | survived |
| One pre-vote is enough to start the election | caught | survived | survived | survived |
| CheckQuorum never steps the leader down | caught | survived | survived | survived |
| CheckQuorum followers still adopt a higher term from a vote request | caught | survived | survived | survived |
| Compaction drops one entry too many | caught | caught (seed 1, host contract) | caught (same) | survived |
| Compaction may pass the applied index | caught | survived | survived | survived |
| Leader sends entries, not a snapshot, below its first index | caught | caught (seed 1, panic) | caught (same) | survived |
| Follower installs a snapshot that is not ahead of its commit index | caught | caught (seed 411, 5 nodes, Leader Completeness) | caught (same) | survived |
| Follower accepts a snapshot whose last entry has another hash | caught | survived | survived | survived |
| Follower keeps its old log after installing a snapshot | caught | caught (seed 1, host contract) | caught (same) | survived |
| Follower treats a message that starts below its snapshot as a mismatch | caught | caught (seed 1, panic) | caught (same) | survived |
| Term hint ignores the first index held | caught | caught (seed 2, panic) | caught (same) | survived |
| Leader sends entries although a batch is outstanding | caught | survived | survived | survived |
| An unanswered batch is never taken for lost | caught | caught (seed 1, liveness) | caught (same) | caught (same) |

The row for reads is what Porcupine adds. With the quorum round skipped, a leader in
a minority partition answers reads from its own stale state. Every Raft
invariant still holds, because nothing about the log is wrong; only the answers
are. A follower that commits `LeaderCommit` as it comes commits past the end of
its own log, and the check in `raftLog.slice` turns that into a panic in every
run; before that check, whether the mutant was caught depended on spare capacity
in a slice. The compaction rows survive the compaction-off column because there
is no compaction to plant them in.

Ten mutants survive every sweep and are caught only by table tests. The Figure 8
hazard needs an exact log that the sweep's new leaders mask by appending their
no-op first, and stale rejections cost speed, not safety. So does a leader that
ignores what is outstanding: it costs traffic, which the sweep does not judge,
and `TestReturningFollowerIsSentEachEntryOnce` fails on it (the script does not
run that test against mutants). The five pre-vote and
CheckQuorum mutants that survive change who may campaign and when a leader gives
up. A wrong answer there costs availability, and the sweep checks safety and
that the cluster converges after the faults stop, which a node that campaigns
too eagerly or a leader that steps down too late does not break. Pre-vote
that ignores the log is still safe, because the real vote checks it. The
needless step-down counter above is a measurement and not a check, so a sweep
does not fail on it. The one pre-vote mutant the sweep caught raises the
receiver's term without a vote. Of the two compaction mutants that survive,
compacting past the applied index is something the simulator's host never asks
for, and a snapshot whose last entry has another hash is something no honest
node sends; the table tests are the only defence against both, and they have it.
The table tests are the primary
defence for these rules, and the sweep is the primary defence for the
interleavings. None of the mutants touches the batching change, so the
sweep's coverage of it comes from the held-back proposals and the invariants,
not from a planted bug that I watched it catch.

[BUGS.md](BUGS.md) lists what the simulator found while this was built: one bug in
the simulator's own bootstrap, and one weakness in its fault model that the
mutation check exposed. No bug in the Raft core, including ReadIndex and the
batching change, has been found by the sweep or by Porcupine. The real-process
fault test below found two bugs the simulator could not, because the simulator
never changes a node's address.

`go build ./... && go vet ./... && go test -race ./...` passes: `integration`,
`node`, `raft`, `sim`, `transport` and `wal` all report ok.

### Pre-vote and CheckQuorum in the simulator

The same 10,000 seeds (100000-109999) at each cluster size, run under all four
settings with compaction every 8 applied entries, per run, on 2026-12-21. A
campaign is a node becoming a candidate; it is each time a node raised its own
term. "Highest term" is the largest term any node reached. A needless step-down
is defined above. Each cell is median / p99 / max over the 10,000 runs. Command:
`go test ./sim -run TestCompareModes -compare -seeds=10000 -seed-start=100000 -modes=off,prevote,checkquorum,on -v`.

3 nodes:

| Setting | Highest term | Campaigns | Leaders elected | Needless step-downs | Runs with one or more |
| --- | --- | --- | --- | --- | --- |
| both off | 135 / 192 / 220 | 228 / 372 / 468 | 15 / 26 / 37 | 3 / 12 / 25 | 9,532 |
| pre-vote only | 15 / 30 / 41 | 16 / 32 / 43 | 12 / 22 / 29 | 0 / 2 / 4 | 2,213 |
| CheckQuorum only | 155 / 201 / 223 | 285 / 411 / 504 | 17 / 27 / 34 | 3 / 11 / 19 | 9,541 |
| both on | 21 / 38 / 50 | 21 / 39 / 54 | 16 / 26 / 32 | 2 / 8 / 16 | 7,808 |

5 nodes:

| Setting | Highest term | Campaigns | Leaders elected | Needless step-downs | Runs with one or more |
| --- | --- | --- | --- | --- | --- |
| both off | 146 / 202 / 232 | 280 / 477 / 676 | 20 / 35 / 46 | 7 / 20 / 36 | 9,940 |
| pre-vote only | 20 / 43 / 57 | 22 / 46 / 60 | 13 / 27 / 38 | 0 / 2 / 3 | 1,903 |
| CheckQuorum only | 161 / 210 / 233 | 335 / 521 / 653 | 20 / 32 / 40 | 5 / 12 / 17 | 9,918 |
| both on | 27 / 50 / 67 | 29 / 53 / 72 | 17 / 30 / 39 | 2 / 7 / 13 | 7,787 |

Medians for both on against both off: the highest term goes from 135 to 21 with
3 nodes and from 146 to 27 with 5, campaigns from 228 to 21 and from 280 to 29,
and needless step-downs from 3 to 2 and from 7 to 2. With 5 nodes fewer leaders
are elected as well (20.8 to 17.6 on average), so the extra terms with the
options off were elections that produced no leader; with 3 nodes the average is
about the same (15.7 and 16.1).

Pre-vote does nearly all of it. CheckQuorum alone does not lower the term: a
candidate whose term is ignored by nodes with a leader never learns that term
and keeps raising it, which is my reading of campaigns going up from 228 to 285.
On top of pre-vote, CheckQuorum raises the needless step-downs from 0.24 to 2.02
a run with 3 nodes (0.21 to 1.87 with 5) and the campaigns by 6 to 7 a run.
The simulator's election timeout is 100 ms, with latency spikes of up to 400 ms
and drop rates up to 30%, so a leader sometimes hears from fewer than a majority
for 100 ms while every link is open, and CheckQuorum then ends its term.
`chainlogd` uses 300 ms, so I expect the cost to be smaller there, but I did not
measure that in the simulator. What CheckQuorum is for, a leader cut off from
its majority stopping within an election timeout, is covered by a table test and
a mutant, not by these counters.

## Measured results

All numbers below are from this Mac (Apple M4 Pro, 12 cores, macOS, Go 1.27.5,
darwin/arm64), measured with `go test` and no `-race`, on 2026-12-20 unless a
section says otherwise. They are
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
code with batching, before flow control (next section). The after run's entries are 17 bytes longer because of the session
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
| After, pre-vote and CheckQuorum off, three more runs | 610, 702, 710 ms | 1.31, 2.36, 1.30 s | 305, 314, 313 ms |
| After, pre-vote and CheckQuorum on, three runs | 444, 453, 431 ms | 0.61, 1.50, 0.63 s | 355, 323, 334 ms |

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
- With pre-vote and CheckQuorum on, the in-process p50 was 431 to 453 ms in
  three runs against 610 to 710 ms with them off in three, and the p99 was
  lower in each pair. The Docker runs below show no change in the p50, and I did
  not find out why it moves here.
- None of this says what a real deployment would do: its nodes would have
  separate disks and a network between them.

### Flow control

Append throughput and latency on 2026-12-21, the commit before flow control
(4cdce7a) against the code with it, three runs each, taken in turn. Same test
and settings as above. The absolute numbers for 16 and 64 clients are higher
than in the table above, for both builds; I did not find out why, so compare
within a table.

| Clients | Before: appends/s | Before p50 | Before p99 | After: appends/s | After p50 | After p99 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 89, 89, 93 | 11.8, 11.1, 11.1 ms | 13.9, 18.4, 16.2 ms | 95, 94, 95 | 10.9, 11.0, 11.0 ms | 13.0, 17.8, 14.8 ms |
| 16 | 449, 603, 538 | 35.1, 23.1, 26.2 ms | 59.4, 49.6, 56.2 ms | 587, 578, 572 | 27.2, 27.5, 28.0 ms | 37.0, 37.1, 38.6 ms |
| 64 | 1,758, 1,731, 1,727 | 36.4, 37.0, 39.0 ms | 58.2, 61.4, 59.4 ms | 2,464, 2,399, 2,441 | 26.0, 26.9, 26.1 ms | 34.1, 34.2, 36.0 ms |

Nothing got worse that three runs can show. With 64 clients throughput is about
1.4 times higher and p99 about 1.7 times lower; with 16 the p99 is lower and the
rest overlaps. I expect the gain is the followers no longer receiving, and
checking the hashes of, entries they already had: before, every `Ready` sent
everything unanswered again, to followers that were keeping up too. I did not
profile it. The failover numbers above were measured before flow control and I
did not repeat them.

### Snapshots and compaction

Measured on 2026-12-20 on the same machine, three nodes in one process over
gRPC on loopback, each with a WAL and an audit store in a temporary directory on
the internal SSD (macOS, `F_FULLFSYNC`), 128-byte payloads, no `-race`. The
numbers are per node. Reproduce with

```sh
CHAINLOG_MEASURE=1 go test -run TestMeasureSnapshots -v -count=1 -timeout 3h ./integration/
```

Disk and restart. 1,000,000 appends from 64 clients, then every node stopped.
"Before" is the commit before this work (0ff3b21): a WAL only, with every
applied entry also held in memory. "Compaction off" is this code with
`--snapshot-every=0`; "every 10,000" is `chainlogd`'s default. Restart to ready
is the time from starting the node to its first Status answer that reports all
1,000,000 entries applied, with the files in the page cache, so it is the cost
of reading and checking them and not of the disk. A node that restarts alone
applies nothing in the before build until a leader tells it the commit index, so
the only comparable figure is all three nodes restarting together, which
includes an election.

| | WAL on disk | Audit store | Total on disk | Restart to ready, one node alone | Restart to ready, all three |
| --- | --- | --- | --- | --- | --- |
| Before (0ff3b21) | 234.0 MB, 4 files | none | 234.0 MB | never reported | 0.84, 0.86, 1.04 s |
| Compaction off | 234.0 MB, 4 files | 234.0 MB | 468.0 MB | 0.65, 0.65, 0.72 s | 1.26, 1.27, 1.27 s |
| Every 10,000 entries | 32.7 MB, 1 file | 234.0 MB | 266.7 MB | 0.35, 0.35, 0.35 s | 0.67, 0.67, 0.67 s |

Three restarts per cell. What the table says:

- With compaction off the node now holds every entry twice, once in the WAL and
  once in the store, so the disk use doubles. That is the price of the audit
  store, and compaction is what pays it back.
- With compaction on the WAL keeps a segment, not the log. The total is 14% more
  than the old WAL alone (266.7 MB against 234.0 MB): the entries once, in the
  store, plus the WAL's tail. The tail is between 10,000 and 20,000 entries plus
  whatever shares a segment with them, here one 32.7 MB segment.
- Restart is faster with compaction on than off (0.35 against 0.65 s) because
  there is less WAL to read, and faster than the old build when all three nodes
  restart (0.67 against 0.84 to 1.04 s). It is not much faster, because the store
  is still read and its hash chain still checked from the first entry, and I
  expect most of the 0.35 s is that; I did not time the parts. Restart time
  still grows with the whole log. Checking the chain on open was the
  requirement, and a restart that did not read the whole store would need a
  checkpoint the node trusts, which I did not add.
- The three runs of each cell are close, but each cell is one build of one
  cluster, not a distribution. The fills took 9m00s (compaction off), 8m49s
  (every 10,000) and 12m42s (before, 1,313 appends per second against about
  1,850). I did not find out why the old build was slower and I would not read it
  as an effect of this change.

Catch-up, on 2026-12-21. A follower is stopped after 1,000 entries, the other
two append 200,000 more with 64 clients, then it is started. Time is from
starting the node to its first Status answer that reports every entry. Bytes are
what crossed loopback toward it, counted by a TCP proxy in front of every node.
"Before" is the commit before flow control (4cdce7a). Three runs of each:

| | Time to catch up | Bytes sent toward it | Snapshots installed |
| --- | --- | --- | --- |
| Before, compaction off | 22.8, 21.0, 21.0 s | 23,660, 23,595, 21,375 MB | 0 |
| After, compaction off | 6.2, 5.8, 5.1 s | 59.8, 59.8, 59.7 MB | 0 |
| Before, every 10,000 | 3.3, 2.8, 1.9 s | 79.7, 80.1, 84.2 MB | 1, 1, 1 |
| After, every 10,000 | 3.4, 2.7, 2.3 s | 50.8, 51.0, 50.9 MB | 2, 2, 2 |

- Before flow control the leader sent 500 to 555 times the bytes of the entries.
  It started a new AppendEntries from `next` at every heartbeat and every commit,
  and each answer to any of them sent the next batch, so every heartbeat added
  another chain sending the same batches (BUGS.md, bug 5).
- About 15 MB of what is left with compaction off is one batch of 256 entries
  delivered 256 times. While the follower is down, the transport holds up to 512
  messages for it, the leader adds the same batch again every time it takes it
  for lost, and all of them arrive when it returns. I counted the entries with a
  temporary print in the node. The transport is what keeps them; I did not
  change it.
- With compaction on, the time did not improve, and the follower now installs
  two snapshots where it installed one. The same queue holds offers of an early
  snapshot, made while the follower was down, so it fetches that one first and
  then the current one.
- A snapshot still catches up faster than AppendEntries, by about 2 times here
  against 7 to 11 times before. A stream of fetched entries costs one disk write at the
  end, where AppendEntries costs one per batch of 256.
- Appending the 200,000 entries with one follower down took 67 to 70 s in these
  runs and 158 to 216 s before. That is the same effect as in the throughput
  table above, on the one follower still up.

## Fault testing with real processes

The simulator injects faults into a model of the cluster. This test injects them
into the real thing: five `chainlogd` processes, each in its own Docker
container with its own WAL volume, talking gRPC over Docker networks. The driver
is `cmd/chaos`. It runs clients against the cluster, breaks it on a seeded
schedule, heals everything, and then checks what the clients were told against
what the nodes hold.

### The cluster

`docker-compose.yml` starts five nodes from a multi-stage `Dockerfile`: a
static binary in a `scratch` image of 29 MB. Each node has a named volume for
`--data-dir` (not a bind mount, so `fsync` goes to the Docker VM's disk and not
through a file-sharing layer) and two networks. The `peer` network carries Raft
traffic; it is the one the driver disconnects containers from, which is what a
partition is here. The `client` network carries the published ports
(`127.0.0.1:8001` to `8005`), so the driver on the host can still ask a node
that is cut off from its peers for its state, and can still send it writes.
That matters: a leader isolated from the others is exactly the node a client
must not be able to read stale data from. On macOS, Docker Desktop runs the
containers inside one Linux VM; see the limits below.

The runs reported below were made before the leader had flow control for
AppendEntries, except the two under "Flow control on real processes".

### Running it

```sh
go run ./cmd/chaos --up --duration 10m     # fresh cluster, then 10 minutes of faults
docker compose down -v                     # remove the nodes, volumes and networks

docker compose up -d --build               # or bring the cluster up yourself
go run ./cmd/chaos --duration 3m --seed 7  # and point the driver at it
```

`--clients` (default 8), `--append-fraction` (0.5), `--barrier` (1 s) and
`--seed` change the run; `--no-faults` runs the workload and the checks alone.
The seed fixes which faults happen and in what order. It does not fix when their
effects land, because the processes and the kernel are real, so a seed repeats
the schedule and not the run. A run leaves `chaos-out/<time>-seed<n>/` with
`faults.log` and `summary.json`; a failing run also gets `history.jsonl` and
Porcupine's HTML view. `.github/workflows/chaos.yml` runs a 3-minute version on
GitHub's Ubuntu runners by hand (`workflow_dispatch` only). Its first run
([2026-12-20](https://github.com/tejalgoyal2/chainlog/actions/runs/50663559405))
passed: 159,868 operations, 20 kills (3 of them the leader), 0 lost writes, 0
applied twice, and 106 of 106 windows linearizable.

### Faults

Every fault is one `docker` command, and the log gives each one a time.

| Fault | Command |
| --- | --- |
| Kill a random node | `docker kill -s KILL`, then `docker start` after 0.5-5 s |
| Kill the leader | the same, on the node with the highest-term "leader" status; each one is a failover measurement |
| Pause a node, or the leader | `docker pause` for 1-8 s, then `docker unpause`: a stall long enough for the others to elect a new leader while the old one still believes it leads |
| Isolate the leader | `docker network disconnect` from the peer network for 2-10 s, then `connect` |
| Split two nodes from three | the two move to a network of their own and leave the peer network, so they can still talk to each other; after 2-10 s they come back |
| Two faults at once | two nodes get two different faults at the same moment |
| Majority loss | three nodes killed together for 1.5-4 s, then started together |

At most two nodes carry a fault at a time, except in a majority-loss episode,
which runs alone. A leader kill runs alone too and holds every other fault back
until a new leader has taken a write, so the failover number is for one leader
lost out of five healthy nodes under client load.

### What it checks

After the faults stop the driver starts every container, reattaches every
network, waits until all five nodes report the same length and head hash, and
then reads every node's whole log through the `Entries` call (`proto/chainlog.proto`).

- No acknowledged append is lost. Every acknowledgement carries an index and a
  hash. Each must be the first appearance of its client id and sequence number
  in the log, at that index, with that hash. Node 1's log is the reference, and
  the driver compares every other node's entries to it field by field (index,
  term, hash, previous hash, payload), so presence on node 1 means presence on all.
- `Verify` passes on every node, and no node counted a hash-chain rejection.
- No request is applied twice. A racing retry can put a second entry for one
  request in the log (see Idempotent appends); the node marks it and counts it
  in `Status.Duplicates`. The driver counts the repeats in the log with the
  state machine's own rule and requires every node's count to be at least that,
  and all the nodes' counts to agree.
- The client history is linearizable.

### Linearizability on real processes

Each client does one operation at a time. An append retries with the same client
id and sequence number until a node acknowledges it, so it is invoked at its
first attempt and returns at the acknowledgement. A read that was refused or
failed has no effect, so it is invoked at its last attempt. Every timestamp
comes from one monotonic clock in the driver. A read returns the node's applied
length and head hash. The driver turns that into what the model needs: the head
must be the hash at that length in the final log (a read that names a state the
log never had is a failure by itself), and the model's state is then the
number of history commands in that prefix and a digest of them.

The history is large: 1.2 million operations in a ten-minute run. Porcupine's
memory grows with the square of the history it is given, and its time with how
many operations overlap, so the driver cuts the history into windows. Every
`--barrier` (one second) it takes a lock that waits for every operation in
flight and holds new ones back. At that instant nothing is in flight, so in any
linearization everything before it comes first. Each window is therefore checked
from the state the previous one ended in, with one read added at the end that
must see exactly that state, and the whole history is linearizable if and only
if every window is. The barrier costs each client a pause of about one
operation's latency per second.

Two choices keep Porcupine fast enough:

- 8 clients, not 32. With 32 clients, windows of about 650 operations did not
  finish in a minute, on a run with no faults at all.
- The model for real runs ignores the order of appends (`lincheck.Start{Unordered: true}`),
  because every ordering of 8 concurrent appends is otherwise a different state.
  The order is checked separately and exactly: if entry X comes before entry Y
  in the log, Y must not have returned before X was invoked. Given that, the
  set model and the ordered model that the simulator uses accept the same
  histories, because inside a window the appends between two reads can be
  rearranged into log order without breaking real time (the argument is in the
  comment on `checkWindows`). `lincheck` holds both models and `sim` still uses
  the ordered one.

The checks have their own tests (`cmd/chaos/check_test.go`): a stale read, a
read that goes backwards, a log order that contradicts real time, a read whose
head hash is not in the log, and a lost acknowledgement are each caught, and a
legal history passes.

### Results

The runs in this section and the two after it were made before snapshots
existed: every node kept its whole WAL. The runs with compaction on are in
Snapshots on real processes, below them.

All runs: 2026-12-20, Apple M4 Pro laptop (12 cores, 24 GB), macOS, Docker
Desktop 29.6.1 (a Linux VM with 12 CPUs and 8 GB, kernel 6.12.76), Go 1.27.5,
8 clients, half appends and half reads, 128-byte payloads.

| Run | Start | Seed | Duration | Operations | Appends acked | Kills (leader) | Pauses | Partitions | Majority losses | Lost writes | Applied twice | Windows ok | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 05:31 | 1797769880681599000 | 10 min | 1,228,386 | 614,285 | 56 (20) | 46 | 28 | 3 | 0 | 0 | 359 / 359 | passed |
| 2 | 05:43 | 1797770576434544000 | 10 min | 913,012 | 456,802 | 58 (17) | 37 | 33 | 3 | 0 | 0 | 269 / 269 | failed: Docker port check |
| 3 | 05:56 | 1797771392010489000 | 5 min | 547,615 | 273,787 | 25 (8) | 26 | 18 | 1 | 0 | 0 | 158 / 158 | passed |
| 4 | 06:12 | 1797772326654175000 | 10 min | 1,179,191 | 590,240 | 53 (19) | 48 | 36 | 3 | 0 | 0 | 337 / 337 | passed |
| 5 | 06:24 | 1797773086361421000 | 10 min | 1,141,464 | 570,168 | 72 (24) | 46 | 31 | 6 | 0 | 0 | 330 / 330 | passed |

Partitions are isolations plus splits. Each run's reads are about as many as
its appends, and every acknowledged append (and every failover probe write) was
found in the log, so "lost writes 0" is out of 614,305, 456,818, 273,795,
590,259 and 570,192 acknowledgements. The final logs agreed entry for entry on
all five nodes, `verify` passed on all five, and no node counted a hash-chain
rejection. Racing retries put 26, 6, 5, 9 and 0 extra entries in the logs; every
one was marked a duplicate by every node and none was applied. The largest
window held 4,670 operations and Porcupine finished every window.

What the table leaves out:

- Run 1 used the first version of the compose file, where Docker gave a node a
  new address whenever it rejoined the peer network. Its failover samples were
  timed from the end of `docker kill` rather than the start, so they are left
  out of the failover table.
- Run 2 is the run that failed. The driver checks that each published port
  answers as the node it belongs to, and it saw 52 answers from the wrong node.
  About 55 seconds around the 400 s mark had no client progress at all, and the
  failover probe gave up after 60 s. The nodes' own logs show node 5 elected
  1.1 s after the leader was killed and leading for the rest of that stretch,
  and every safety check in the run came out clean (0 lost, 269 of 269 windows).
  I read this as Docker Desktop's port forwarding, not chainlog: in two later
  aborted runs the same thing started within seconds of a node rejoining the
  peer network. Pinning every node's address (the compose file now does)
  removed it: no wrong answer in runs 4 and 5. The check was a failure when
  run 2 ran. I then made it a warning, counted in the summary, because it
  describes Docker and not the cluster. I have not proved the cause; the
  evidence is the correlation and its absence afterwards.
- Run 3 was 5 minutes.
- Run 4 reports 2 failed fault commands. They were `network create` and
  `network disconnect` on a split network that an earlier run of mine, killed
  with `kill -9`, had left behind; the driver now removes such leftovers when
  it starts a cluster.
- Earlier runs are not in the table: three of 45 to 120 seconds, which found the
  two bugs in BUGS.md and showed that Porcupine could not keep up with 32
  clients, and two runs I stopped when the port problem appeared. The bugs were
  fixed before runs 1 to 5. Runs 4 and 5 therefore cannot show the address
  bugs coming back, because the fixed addresses mean no node's address changes
  any more; `TestPeerFollowsNameToNewAddress` covers the transport fix.

### Pre-vote and CheckQuorum on real processes

Six runs of 5 minutes, three with the options off and three with them on, at
seeds 101, 102 and 103, on 2026-12-20 on the same machine and Docker VM as the
runs above (8 clients, half appends and half reads, 128-byte payloads). The off
runs used a build from before the options were added to the core; with them off
the core behaves as it did, which the golden trace of seed 1 pins. The on runs
used the default `chainlogd`. A seed repeats the fault schedule and not the
run, so the fault counts differ a little between a pair. The driver now also
polls every node's status every 100 ms and reads the terms in the final log.

| Setting | Seed | Operations | Appends acked | Kills (leader) | Pauses | Partitions | Majority losses | Lost writes | Applied twice | Windows ok |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| off | 101 | 630,709 | 315,281 | 28 (9) | 25 | 17 | 1 | 0 | 0 | 192 / 192 |
| off | 102 | 530,968 | 265,395 | 23 (7) | 27 | 19 | 1 | 0 | 0 | 158 / 158 |
| off | 103 | 509,185 | 254,884 | 34 (12) | 26 | 16 | 2 | 0 | 0 | 154 / 154 |
| on | 101 | 746,826 | 373,422 | 29 (8) | 25 | 16 | 1 | 0 | 0 | 204 / 204 |
| on | 102 | 833,583 | 416,674 | 24 (9) | 20 | 21 | 0 | 0 | 0 | 229 / 229 |
| on | 103 | 633,660 | 317,095 | 36 (9) | 26 | 15 | 3 | 0 | 0 | 177 / 177 |

| Setting | Seed | Highest term at the end | Terms with a leader in the final log | Failover samples | p50 | p90 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| off | 101 | 239 | 61 | 9 | 437 ms | 605 ms | 605 ms | 605 ms |
| off | 102 | 220 | 67 | 7 | 463 ms | 1,918 ms | 1,918 ms | 1,918 ms |
| off | 103 | 246 | 81 | 12 | 451 ms | 1,320 ms | 1,346 ms | 1,346 ms |
| on | 101 | 39 | 38 | 8 | 383 ms | 1,427 ms | 1,427 ms | 1,427 ms |
| on | 102 | 39 | 39 | 9 | 438 ms | 955 ms | 955 ms | 955 ms |
| on | 103 | 53 | 53 | 9 | 422 ms | 1,318 ms | 1,318 ms | 1,318 ms |

Every run had 0 lost acknowledged writes, 0 requests applied twice, `verify`
clean on all five nodes, final logs equal on all five, and every window
linearizable.

- Terms. The highest term at the end was 220 to 246 with the options off and 39
  to 53 with them on; the terms that had a leader went from 61 to 81 down to 38
  to 53. With them off, 153 to 178 of each run's terms never had a leader (the
  highest term minus the terms in the log, which counts only leaders that
  committed something); with them on, 0 or 1. A term with no leader is an
  election that failed or a node that raised its term alone, which is what the
  options exist to stop. The count of leaders still follows the schedule: each
  leader kill, long pause, isolation and split that takes the leader away needs
  a new one.
- Work done. The three on runs acknowledged 1,107,191 appends and the three off
  runs 835,560. I did not isolate the cause. Fewer leaderless terms means fewer
  stretches without a leader, which is the obvious reading, but the fault
  timing differed between the runs, and the first off run overlapped with
  builds and tests I was running on the same machine.
- Failover is covered below. It did not change by an amount these samples can
  show.
- The driver's `leader_terms_seen` (polling) was 60, 66 and 78 with the options
  off and 38, 39 and 53 with them on, against 61, 67 and 81 and 38, 39 and 53
  in the logs. It misses a leader that lived less than one poll.

### Failover on real processes

For each leader `SIGKILL`: the time from the start of the `docker kill` command
to the first append acknowledged to a separate probe client. The signal lands
somewhere inside the command, which takes a median of about 260 ms to return,
so each sample overstates the true failover by up to that much. The election
timeout is 300 to 600 ms (the defaults).

| Pre-vote and CheckQuorum | Samples | p50 | p90 | p99 | max | min | Over 1 s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| off, runs 3, 4 and 5 | 51 | 430 ms | 954 ms | 3,074 ms | 3,074 ms | 345 ms | 5 |
| off, seeds 101 to 103 | 28 | 445 ms | 1,320 ms | 1,917 ms | 1,917 ms | 347 ms | 4 |
| on, seeds 101 to 103 | 26 | 421 ms | 954 ms | 1,426 ms | 1,426 ms | 326 ms | 2 |

Every leader kill in those runs had a new leader taking writes within the 60 s
limit.

Pre-vote and CheckQuorum make no difference to failover that 26 to 28 samples
can show. The p50 moved by 24 ms, which is inside the spread between the runs
of one setting. The slowest samples are lower with the options on, and I would
not read that as a result: a p99 here is the single slowest sample. The options
stop a returning node from deposing a leader; they do not stop two
pre-candidates both gathering a pre-vote majority and then splitting the real
vote, so the slow failovers that look like split votes (1.3 to 1.4 s with the
options on) are still there. I did not check that those are split votes.

For comparison, the in-process measurement above (three nodes on loopback, 30
runs, stopping the leader's server) gave a p50 of 805 ms and a p99 of 2.07 s.
The real-process p50 is lower, and I do not have a firm explanation. The
simulator and the in-process test both ran three nodes and the Docker runs five;
with five nodes there are four followers drawing election timeouts, and the
shortest of four draws from 300-600 ms comes sooner than the shortest of two.
That is a guess and I did not test it. With 19 to 60 samples a p99 is the single
slowest sample, and the slow ones here (1.2 to 3 s) are what a split vote or two
looks like: the next round costs another full timeout.

### Snapshots on real processes

Three runs of 5 minutes at seeds 201, 202 and 203, on 2026-12-20 on the same
machine and Docker VM as the runs above, with 8 clients, half appends and half
reads, 128-byte payloads, and the compose file's default of a compaction every
200 applied entries (`SNAPSHOT_EVERY`). Each started from a fresh cluster
(`docker compose down -v` between runs). The command was
`go run ./cmd/chaos --up --duration 5m --seed N`. The driver counts snapshots
from each container's log, which keeps everything the container printed across
its restarts; the nodes' own counters start again at zero when a node is killed.

| Seed | Duration | Operations | Appends acked | Kills (leader) | Pauses | Partitions | Majority losses | Snapshots taken | Installed | Transfers failed | Lost writes | Applied twice | Verify failures | Windows ok | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 201 | 5m05s | 700,893 | 350,896 | 29 (7) | 25 | 14 | 3 | 6,543 | 100 | 0 | 0 | 0 | 0 | 206 / 206 | passed |
| 202 | 5m01s | 795,552 | 398,690 | 31 (11) | 21 | 18 | 1 | 7,292 | 149 | 0 | 0 | 0 | 0 | 224 / 224 | passed |
| 203 | 5m00s | 657,655 | 328,826 | 30 (6) | 27 | 16 | 4 | 6,006 | 181 | 1 | 0 | 0 | 0 | 187 / 187 | passed |

After each run the final checks read every node's whole log through `Entries`,
which is now served from the audit stores (350,947, 398,743 and 328,876 entries),
and compared nodes 2 to 5 with node 1 entry by entry. All 350,903, 398,701 and
328,832 acknowledged appends were found, at the index and with the hash they
were acknowledged with. Every run ended with the Raft log on each node starting
within 200 to 400 entries of the end of the log (for example, after 350,644 to
350,706 of 350,947 in run 1), so compaction was running up to the last entry. The
largest window held 4,491, 4,508 and 4,657 operations and Porcupine finished all
of them. Racing retries put 1, 0 and 0 extra entries in the logs, each marked a
duplicate by every node.

What the table leaves out: one snapshot transfer failed in run 203. I did not
look at why before the containers were removed, so I cannot say. A transfer that
fails because the leader was killed or partitioned mid-stream is expected, and
the leader repeats the snapshot at its next heartbeat; the run's checks passed. A
"snapshots installed" count is a node adopting a snapshot from a leader, which
happened 100 to 181 times in five minutes. I expect most were nodes that were
killed or cut off for a few seconds while the others wrote more than a few
hundred entries, but I did not tie them to faults. A seed
repeats the fault schedule and not the run, so I cannot say what any one fault did
to the nodes in a run.

### Flow control on real processes

Seeds 201 and 202 again on 2026-12-21, with the same command and settings, on
the code with flow control:

| Seed | Duration | Operations | Appends acked | Kills (leader) | Pauses | Partitions | Majority losses | Snapshots taken | Installed | Transfers failed | Lost writes | Applied twice | Verify failures | Windows ok | Result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 201 | 5m05s | 810,123 | 405,806 | 29 (7) | 24 | 14 | 3 | 7,550 | 150 | 3 | 0 | 0 | 0 | 196 / 196 | passed |
| 202 | 5m01s | 779,699 | 390,776 | 35 (11) | 20 | 16 | 1 | 7,408 | 125 | 0 | 0 | 0 | 0 | 189 / 189 | passed |

All 405,813 and 390,787 acknowledged appends, probe writes included, were found
where they were acknowledged. Failover p50 / max was 437 / 518 ms (7 samples)
and 406 / 510 ms (11), against 436 / 500 and 415 / 542 ms for the same seeds
before, so I see no change. Three snapshot transfers failed in run 201, and I
again did not look at why before the containers were removed. More writes in run
201 and fewer in run 202 than before is the spread between runs, not a
throughput result.

### What this does not test

- One machine. Docker Desktop on a Mac runs every container in one Linux VM,
  so the nodes share a kernel, a CPU and a disk. These are not separate
  machines, the network between them is a virtual bridge, and `docker network
  disconnect` is a clean cut: no latency, no loss, no reordering, no half-open
  link.
- `fsync` goes to the VM's virtual disk. I did not check that the VM's disk
  honours a flush down to the Mac's SSD, so the throughput here (about 1,000
  acknowledged appends per second with 8 clients) is not comparable with the
  `F_FULLFSYNC` numbers in the measured results above, and I would not quote it.
- No clock skew. Every container shares the VM's clock, and `docker pause`
  stalls a process without moving the clock, which is the only time fault here.
- No disk faults: no full disk, no torn write injected on purpose. `SIGKILL`
  does leave whatever the process had half written, and the nodes recovered from
  it dozens of times per run.
- The schedule is seeded and the outcome is not. A failing seed does not
  replay the failure.
- Docker Desktop's port forwarding broke the harness, not the cluster: see
  BUGS.md. The compose file pins every address to avoid it.
- Ten minutes is short. A bug that needs a rare interleaving is more likely to
  show in the simulator's 24,000 runs than here.

## Layout

```
raft/    the deterministic core
  node.go       Step / Tick / Propose / ReadIndex / Compact / Ready; election with pre-vote and CheckQuorum, replication, commit rule, snapshots
  log.go        in-memory log with an offset, the hash chain, conflict detection, unstable suffix
  chain.go      hash function, NewEntry, Verify
  types.go      Entry, Snapshot, Message, HardState, ReadState, Ready
sim/     the simulator
  cluster.go    virtual clock event loop, hosts the nodes, persists, sends, applies
  faults.go     chaos schedule, crash/restart, healing, final checks
  client.go     simulated clients, client requests, the history
  linearize.go  turns the simulator's history into lincheck's
  network.go    link faults; queue.go event queue; rand.go seeded PRNG; trace.go
  snapshot.go   compaction, snapshot transfer in chunks, installs and their checks
  invariants.go the checkers
lincheck/  the sequential model of the log and the Porcupine check, shared by sim and cmd/chaos
wal/     the on-disk store
  doc.go        format, durability and recovery rules
  log.go        Open, Save, Close, segment rotation
  replay.go     replay and the torn-write vs corruption decision
  record.go     record encoding and CRC; sync*.go fsync per platform
  export.go     the framing and fsync helpers that store shares
store/   the audit store of applied entries: append-only, hash-chained, never compacted
node/    runtime around one raft.Node
  node.go       the event loop, the Ready contract, proposal batching
  snapshot.go   compaction, restart recovery, fetching a snapshot's entries
  client.go     AppendOnce, Read, Status, Verify
  reads.go      ReadIndex bookkeeping and the step-down rule
  auditlog.go   the state machine over the audit store, and the session table
  payload.go    the entry header with client id and sequence number
  storage.go    the Storage interface and an in-memory implementation
transport/  gRPC peer streams, client API server, generated code in pb/
proto/   chainlog.proto; `make proto` regenerates transport/pb
internal/daemon  wires a node, its sender and its two gRPC servers together
cmd/chainlogd    the node binary
cmd/chainlog     the client
cmd/chaos        the real-process fault test driver: workload, faults, final checks
  faults.go     the fault schedule     check.go     the final checks and the windowed Porcupine run
  workload.go   clients and history    failover.go  the failover probe
  terms.go      polls node terms and leaders during the run
Dockerfile, docker-compose.yml   the five-node cluster the driver runs against
.github/workflows/chaos.yml      manual 3-minute chaos run
integration/     three real nodes over gRPC with a WAL and an audit store: replication, failover, restart, retries, snapshots, measurements
scripts/mutation-check.sh
```

## Scope

In: leader election with pre-vote and CheckQuorum, log replication, the commit
rule, persistence of term, vote and log on a write-ahead log, the
conflict-index optimisation, the hash chain, ReadIndex reads, idempotent
appends, batching, flow control for AppendEntries, snapshots and log compaction
with an audit store that keeps every entry, gRPC peers and clients, the
simulator with its clients and checkers, and Porcupine on the client history.

Out for now:

- Reads on followers, or forwarding them to the leader.
- Membership changes. The peer set is fixed at start.
- Leader leases. Reads use ReadIndex, which costs a heartbeat round a read.
- Mixed settings. Every node of a cluster should run the same pre-vote and
  CheckQuorum settings; a cluster that mixes them is not tested.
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

Limits of snapshots. The audit store is never compacted, so disk use grows with
the log; what compaction bounds is the Raft log and the WAL, to between N and 2N
entries past the snapshot plus up to a segment (see Storage), and the node's
memory. A snapshot carries no cluster configuration, because the peer set is
fixed. A transfer pulls from the node that offered the snapshot and is not rate
limited. A node that restarts mid-transfer asks again from the end of its store,
so it does not start over. The entries it fetched are checked against its own
chain and the snapshot's hash, and a hash that does not match is refused; they are
not compared with a second node.

## What is next

The transport should not deliver what was queued for a peer while it was down:
on the catch-up above it accounts for about 15 MB of repeats and an extra
snapshot install. One batch outstanding also caps a follower at 256 entries per
round trip, which loopback hides; on a network with real latency a small window
of batches may be needed, and I have not measured it. Network faults that delay
and drop instead of cutting cleanly (for example `tc netem` inside the
containers).
