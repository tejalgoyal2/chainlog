# Bugs the simulator found

Every entry has the seed, the symptom, the root cause and the fix. Replay a seed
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

## What the sweep did not find

No bug in the Raft core, the hash chain or ReadIndex has been found by the sweep
or by Porcupine. The current code passes 2,000 seeds and 10,000 further seeds
(100000-109999) for each of 3 and 5 nodes with every fault on, with Porcupine
checking every client history; see the README for the numbers. That
is evidence, not proof: the sweep samples a large space of schedules and
checkers only check what they were written to check.

## Smaller things hit along the way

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
