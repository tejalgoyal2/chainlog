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

## 5. A far-behind follower was sent every batch hundreds of times (found by measuring snapshots)

Symptom: a follower stopped while 200,000 entries (about 42.6 MB) were appended,
then restarted with snapshots off, took 21 to 23 seconds to catch up, and the
leader sent 21,375 to 23,660 MB toward it, 500 to 555 times the data.
`TestMeasureSnapshots` in `integration` counts the bytes through a TCP proxy.
Nothing was wrong with the result: the follower's log was identical afterwards.

Root cause: In `raft/node.go`, the leader sent AppendEntries from `next[p]` at
every heartbeat and every commit, and each success answer to any of them sent
the next batch. Nothing limited how many batches were outstanding, so while a
follower was far behind every heartbeat started another chain that sent the same
batches. The follower stored the first copy and accepted the rest as duplicates.
It was not only followers that were behind: every `Ready` with new proposals sent
everything unanswered again, and in the simulator with no faults at all a
follower that was keeping up was delivered about three times the entries it
wrote.

Fix: flow control in the core. One batch of entries is outstanding to a follower
at a time. While it is, heartbeats carry no entries, and only an answer that
covers the batch releases it, so no second chain can start. A rejection resends
at once, and a batch unanswered for two heartbeat intervals is sent again. The
same catch-up now takes 5.1 to 6.2 s and 59.8 MB, and with 1, 16 and 64 clients
appending, throughput and latency are no worse than before (README, "Flow
control" and "Snapshots and compaction").

What it costs, and what is left:

- A lost batch waits out the two heartbeat intervals. In simulator seeds with
  drops and no compaction, clients get about 5% fewer commands acknowledged
  than before. I first used four intervals, which cost 8 to 9% and made one of
  500 compaction-off linearizability checks time out, over the sweep's limit;
  I compared one, two and four on a separate range of seeds and took two.
  One interval is shorter than the simulator's slowest round trip and sent
  followers 18 to 36% more than they needed, with no faults, in the seeds I read.
- About 15 MB of the 59.8 MB is one batch delivered 256 times: the transport
  keeps what was queued for a follower while it was down and delivers it all
  when the follower returns. With snapshots on, the same queue makes the
  follower install an outdated snapshot before the current one.

Lesson: a replication test that checks the result cannot see a protocol that
works by sending everything many times. The simulator counted messages, not
entries. It now counts the entries delivered to each node against the entries it
had to write, and a test fails if the first passes 1.1 times the second.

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
