# Bugs the simulator found

Every entry has the seed or test, the symptom, the root cause and the fix (or says there is none yet). Replay a seed
with `go test ./sim -run TestReplay -seed=N -nodes=K -v`. The replay command
reproduces the failure only on the commit named in the entry; after the fix the
same seed passes.

## 1. Nodes started as one-node clusters (seed 42, 5 nodes)

Symptom: `Leader Completeness violated at t=1451: leader 3 of term 10 lacks
index 1, committed in term 1`. In the trace, node 1 became leader of term 1 at
t=140 with no vote request answered, and went on to "commit" six entries while
the other four nodes still had empty logs.

Root cause: A bug in the simulator's bootstrap, not in the Raft core. The
cluster built each raft node while still appending the node slots to its list,
and derived the peer list from that list's current length. Node 1 therefore saw
the peer set `{1}`, was a quorum of one, elected itself on its first timeout and
committed alone. When the rest of the cluster later elected a real leader, it
had never seen those entries. The checker caught it as lost committed data.

Fix: Create every node slot first, then start the nodes (`boot` in
`sim/cluster.go`).

Lesson: `raft.New` accepts a one-node cluster as valid, so a miswired peer
list is silent. A membership-aware host would validate the peer list against its
configuration; that lands with membership changes.

## 2. The fault model could not reach a lost-vote bug (found by mutation analysis)

Symptom: `scripts/mutation-check.sh` plants known Raft mistakes into a copy of
the code. The mutant "votedFor is not persisted" survived 3000 seeds per cluster
size, although it is a textbook safety bug: a node that votes, crashes and
restarts can vote again in the same term, so two candidates both win.

Root cause: A weakness in the simulator, not in the Raft core. Crashes landed
at uniformly random moments. The bug only shows if a node is killed within
milliseconds of granting a vote and is back before a competing candidate's
request arrives, a window that uniform crashes almost never hit (3 double votes
in 300 seeds, none of which produced two leaders). The first attempt at aiming
crashes at voters read the persisted vote, which the mutant never wrote, so the
mutant switched the aiming off.

Fix: Two targeted crash points driven by the seeded chaos schedule:
crash-on-vote (the node dies 0-2 ms after sending a granted vote and is back
within 10 ms) and crash-on-propose (a leader dies right after accepting a
command). The vote is detected from the outgoing message, so the aim does not
depend on the code under test. The mutant is now caught at seed 541 (3 nodes).

## 3. A node bound the address its name resolved to at start (found by the real-process fault test)

Symptom: in a 45-second run on five Docker containers, a minority split healed
and node 4 never caught up. It stayed a candidate at ever higher terms
(commit 13,101 while the others were at 60,908), and the cluster had no leader
for as long as I let it run (term 518 after three minutes). The other nodes
logged `dial tcp 172.19.0.5:7000: connect: connection refused` for peer 4
while its container was up and its own log showed it campaigning.

Root cause: `chainlogd` listened on its own entry in `--peers`, which is a name
(`peer4:7000`). `net.Listen` resolves a name once and binds the address it got.
Reattaching the container to its network (`docker network connect`) gave it a
new address, and the listener stayed on the old one. The node could send and
not receive. Without pre-vote, each of its campaigns carried a higher term and
deposed whichever leader the other four had just elected, so the cluster could
not settle. The core did nothing wrong; the deployment code did.

Fix: `--peer-listen` sets the bind address apart from the address peers dial
(`cmd/chainlogd/main.go`). The compose file passes `0.0.0.0:7000`. The unit test
`TestPeerBindAddr` only checks which address is chosen; the evidence that it
works is the fault runs in the README, which isolate and rejoin nodes dozens of
times with no node left deaf.

Lesson: a node that can send but not receive is the asymmetric partition the
simulator already injects, and the sweep never needed it to find a bug because
the simulator never changes an address. Pre-vote would have kept this one to a
bounded disruption (see Scope in the README).

## 4. Peer names were looked up once, then at most every 30 seconds (found by the real-process fault test)

Symptom: in a 60-second run, after the leader was killed, no append was
acknowledged for the next 60 seconds although four healthy nodes were up.
Node 1's log showed `dial tcp 172.19.0.4:7000: i/o timeout` for peer 4. That
address was by then node 5's, because the faults had moved containers on and
off the peer network and Docker had handed the addresses out again.

Root cause: the peer sender gave gRPC the name `peer4:7000`. gRPC's DNS
resolver looks a name up when the channel is created and then at most once
every 30 seconds, whatever happens to the connection. A peer that came back at
a different address was dialled at the old one: refused, silent, or answered by
whoever held it now. The raft core drops a message whose `To` is not its own id,
so the misdelivered ones were lost without harm, which is why this cost
availability and not safety.

Fix: the sender uses gRPC's passthrough resolver and its own dialer, so every
connection attempt resolves the name again (`transport/peers.go`).
`TestPeerFollowsNameToNewAddress` moves a peer to a new listener between two
connections and checks that messages follow. I did not run the old transport
against the fixed compose file, so I cannot separate this bug's share of the
60-second outage from other changes made at the same time; the log line and the
absence of any such outage in the runs that followed are the evidence.

## 5. A far-behind follower was sent every batch hundreds of times (found by measuring snapshots, not fixed)

Symptom: a follower stopped while 200,000 entries (about 42.6 MB) were appended,
then restarted with snapshots off, took 20 seconds to catch up, and the leader
sent 24,051 MB toward it, about 560 times the data. `TestMeasureSnapshots` in
`integration` counts the bytes through a TCP proxy. Nothing was wrong with the
result: the follower's log was identical afterwards.

Root cause: In `raft/node.go`, the leader sends AppendEntries from `next[p]` at
every heartbeat and every commit, and each success answer to any of them sends
the next batch. Nothing limits how many batches are outstanding, so while a
follower is far behind every heartbeat starts another chain that sends the same
batches. The follower stores the first copy and accepts the rest as duplicates.
About 660 heartbeats fall in 20 seconds, which matches the factor. A follower
within a batch or two of the leader is not affected, which is why no test or
sweep saw it.

Fix: none yet. It needs flow control: one batch outstanding to a follower that
is far behind, and a send from a heartbeat only when nothing is outstanding or
the outstanding batch has timed out. That changes the messages the simulator
pins and the latency the throughput table measures, so it should be its own
change with its own measurement. Snapshots hide it for the bulk of a long
absence (73.5 MB in the same test with snapshots on).

Lesson: a replication test that checks the result cannot see a protocol that
works by sending everything many times. The simulator counts messages, not
bytes, and a byte count per follower would have shown this.

## What the real-process runs did not find

Across the runs in the README (every kill, pause and partition on the schedule,
with the leader a frequent target) no acknowledged write was lost, no node's
log differed from another's, `verify` passed everywhere, and Porcupine accepted
every window. The two bugs above are about how nodes find each other. Nothing in
`raft`, `wal`, ReadIndex or the batching has failed under real processes.

## What the simulator sweep did not find

No bug in the Raft core, the hash chain or ReadIndex has been found by the sweep
or by Porcupine. The current code passes 2,000 seeds and 10,000 further seeds
(100000-109999) for each of 3 and 5 nodes with every fault on, with Porcupine
checking every client history; see the README for the numbers. That
is evidence, not proof: the sweep samples a large space of schedules and
checkers only check what they were written to check.

## Smaller things hit along the way

- Docker Desktop (Docker 29.6.1, macOS) forwarded a published port to the wrong
  container several times: the host port of one node answered as another, for
  the rest of the run or until the container restarted. It started within
  seconds of a node rejoining the peer network. I first suspected two network
  commands running at once and serialized them, which did not help. Giving
  every node a fixed address on both networks did: no wrong answer in two
  10-minute runs. I do not know the mechanism. It is the platform, not
  chainlog, but a client that cannot reach the leader sees an outage the
  cluster does not have, so the driver checks the id every Status answer
  carries and logs each mismatch.
- Porcupine does not finish on 32 concurrent clients. Windows of 650 operations
  timed out at a minute even on a fault-free run, because every subset of the
  concurrent appends is a state to try. The driver uses 8 clients and a model
  that ignores the order of appends, and checks that order against the log
  separately (README, "Fault testing with real processes").

- `-trace` is already a flag of `go test` (it writes an execution trace), so the
  first replay flag silently overwrote its own output. Renamed `-trace-out`.
- Porcupine's search blew up on the first client model: histories of about 1,000
  operations with a few dozen pending appends did not finish in 20 seconds. Each
  pending append stays concurrent with every later operation, and the digest the
  model compares encodes order, so permutations of unpinned appends cannot be
  merged. Two changes fixed it: pending appends that were never applied
  anywhere are dropped before checking (a pending operation may be left out
  anyway, so the verdict is the same), and the client timeout went from 300-600
  ms to 1-2 s, so an append that commits during an election returns normally
  instead of staying pending. One seed in 24,000 (101055, 3 nodes) still takes
  more than 10 seconds and is reported as inconclusive.
- Writing ReadIndex, a finished round started the next one without broadcasting
  its heartbeats, so queued reads waited for the next tick. The batching table
  test caught it before the simulator ran.
