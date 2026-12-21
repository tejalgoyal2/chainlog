#!/bin/sh
# Shows that the simulator can actually catch bugs: each mutant (a known
# Raft mistake patched into a throwaway copy of the repo) must be caught by the
# table tests, the seed sweep, or both. The sweep is run twice: once with only
# the continuous invariants (-lin-every=0) and once with Porcupine checking the
# client history as well, to show what each layer adds, and a third time with
# compaction off, because with it on a follower never falls far enough behind
# for the replication path to see a long catch-up. A mutant no suite
# catches means the checkers or the fault model are too weak, and the script
# exits non-zero.
#
#   scripts/mutation-check.sh [seeds]       # default 300 seeds per cluster size
set -u
SEEDS=${1:-300}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
survived=0

# verdict OUTPUT: "survived", or "caught: <first failing seed>"
verdict() {
  if echo "$1" | grep -q '^ok'; then
    echo survived
  elif echo "$1" | grep -q 'linearizability check inconclusive' && ! echo "$1" | grep -qE 'violated|not linearizable|panic:'; then
    # A Porcupine timeout fails the sweep but is not a catch.
    echo "survived (a linearizability check timed out: $(echo "$1" | grep -m1 'inconclusive' | sed -E 's/.*(seed [0-9]+).*/\1/'))"
  else
    echo "caught: $(echo "$1" | grep -m1 -E 'seed [0-9]+ \(|panic:' | sed 's/^ *[^ ]* //' | cut -c1-100)"
  fi
}

# mutant NAME FILE PERL_SUBSTITUTION
mutant() {
  name=$1; file=$2; expr=$3
  rm -rf "$TMP/repo" && mkdir "$TMP/repo"
  (cd "$ROOT" && tar --exclude=.git -cf - .) | (cd "$TMP/repo" && tar xf -)
  before=$(cksum <"$TMP/repo/$file")
  perl -0pi -e "$expr" "$TMP/repo/$file"
  if [ "$before" = "$(cksum <"$TMP/repo/$file")" ]; then
    echo "SKIP  $name: patch did not apply"; survived=1; return
  fi
  if ! (cd "$TMP/repo" && go build ./... 2>/dev/null); then
    echo "SKIP  $name: mutant does not compile"; survived=1; return
  fi
  unit=$(cd "$TMP/repo" && go test ./raft 2>&1)
  if echo "$unit" | grep -q '^ok'; then u="survived"; else u="caught"; fi
  inv=$(cd "$TMP/repo" && go test ./sim -run TestSeeds -seeds="$SEEDS" -lin-every=0 2>&1)
  lin=$(cd "$TMP/repo" && go test ./sim -run TestSeeds -seeds="$SEEDS" 2>&1)
  off=$(cd "$TMP/repo" && go test ./sim -run TestSeeds -seeds="$SEEDS" -lin-every=0 -snap-every=0 2>&1)
  echo "$name"
  echo "    table tests:           $u"
  echo "    sweep, invariants:     $(verdict "$inv")"
  echo "    sweep, + Porcupine:    $(verdict "$lin")"
  echo "    sweep, no compaction:  $(verdict "$off")"
  if [ "$u" = survived ] && [ "$(verdict "$lin")" = survived ] && [ "$(verdict "$off")" = survived ]; then survived=1; fi
}

mutant "commit entries from older terms (Figure 8)" raft/node.go \
  's/if t, _ := n\.log\.term\(q\); t != n\.term \{\n\t\treturn\n\t\}//'
mutant "follower commits LeaderCommit, not min(LeaderCommit, last new entry)" raft/node.go \
  's/minU64\(m\.LeaderCommit, lastNew\)/m.LeaderCommit/'
mutant "grant votes without the log up-to-date check" raft/node.go \
  's/grant := canVote && n\.logUpToDate\(m\)/grant := canVote/'
mutant "votedFor is not persisted" raft/node.go \
  's/return HardState\{Term: n\.term, VotedFor: n\.votedFor\}/return HardState{Term: n.term}/'
mutant "leader counts a majority as one less than a quorum" raft/node.go \
  's/func \(n \*Node\) quorum\(\) int \{ return len\(n\.peers\)\/2 \+ 1 \}/func (n *Node) quorum() int { return len(n.peers) \/ 2 }/'
mutant "follower truncates on every AppendEntries, even for entries it already has" raft/node.go \
  's/if off >= 0 \{/if true {\n\t\tif off < 0 {\n\t\t\toff = 0\n\t\t}\n\t\tif len(m.Entries) == 0 {\n\t\t\tgoto done\n\t\t}/; s/(\tlastNew := m\.PrevLogIndex)/done:\n$1/'
mutant "no-op not appended by new leader" raft/node.go \
  's/\te := n\.log\.appendNew\(n\.term, nil\)\n\tn\.match\[n\.self\] = e\.Index\n\tn\.next\[n\.self\] = e\.Index \+ 1\n/\tn.match[n.self] = n.log.lastIndex()\n/'
mutant "leader serves reads without the quorum confirmation" raft/node.go \
  's/if n\.quorum\(\) == 1 \{\n\t\tn\.finishRound\(\)/if true {\n\t\tn.finishRound()/'
mutant "stale AppendEntries rejections move nextIndex forward" raft/node.go \
  's/\tif next >= n\.next\[p\] \{\n\t\treturn \/\/ stale or duplicate rejection: we already moved past it\n\t\}//'

mutant "pre-vote raises the receiver's term" raft/node.go \
  's/(resp := Message\{Type: MsgPreVoteResp, To: m\.From, Term: n\.term\}\n)/$1\tif m.Term > n.term {\n\t\tn.term = m.Term\n\t}\n/'
mutant "pre-vote ignores whether the candidate's log is up to date" raft/node.go \
  's/if m\.Term > n\.term && n\.logUpToDate\(m\) && !n\.heardFromLeader\(\) \{/if m.Term > n.term \&\& !n.heardFromLeader() {/'
mutant "pre-vote granted although a leader was heard from lately" raft/node.go \
  's/if m\.Term > n\.term && n\.logUpToDate\(m\) && !n\.heardFromLeader\(\) \{/if m.Term > n.term \&\& n.logUpToDate(m) {/'
mutant "one pre-vote is enough to start the election" raft/node.go \
  's/if granted >= n\.quorum\(\) \{\n\t\tn\.startElection\(\)/if granted >= 2 {\n\t\tn.startElection()/'
mutant "CheckQuorum never steps the leader down" raft/node.go \
  's/if n\.cfg\.CheckQuorum && !n\.heardFromQuorum\(\) \{/if false {/'
mutant "CheckQuorum followers still adopt a higher term from a vote request" raft/node.go \
  's/if m\.Type == MsgVote && n\.cfg\.CheckQuorum && n\.heardFromLeader\(\) \{/if false {/'

mutant "compaction drops one entry too many" raft/log.go \
  's/rest := l\.ents\[i-l\.offset\+1:\]/rest := l.ents[i-l.offset+2:]/'
mutant "compaction may pass the applied index" raft/node.go \
  's/if index > n\.applied \{/if false {/'
mutant "leader sends entries, not a snapshot, below its first index" raft/node.go \
  's/if prev < n\.log\.offset \{\n\t\t\/\/ The entry before/if false {\n\t\t\/\/ The entry before/'
mutant "follower installs a snapshot that is not ahead of its commit index" raft/node.go \
  's/if s\.Index <= n\.commit \{/if false {/'
mutant "follower accepts a snapshot whose last entry has another hash" raft/node.go \
  's/if n\.log\.hash\(s\.Index\) != s\.Hash \{/if false {/'
mutant "follower keeps its old log after installing a snapshot" raft/node.go \
  's/\tn\.log\.reset\(s\)\n//'
mutant "follower treats a message that starts below its snapshot as a mismatch" raft/node.go \
  's/if m\.PrevLogIndex < n\.log\.offset \{/if false {/'
mutant "term hint ignores the first index held" raft/log.go \
  's/for i > l\.firstIndex\(\) &&/for i > 1 \&\&/'

mutant "leader sends entries although a batch is outstanding" raft/node.go \
  's/return n\.inflight\[p\] != 0 && [^\n]*/return false/'
mutant "an unanswered batch is never taken for lost" raft/node.go \
  's/return n\.inflight\[p\] != 0 && [^\n]*/return n.inflight[p] != 0/'

exit $survived
