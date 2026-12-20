package raft

import "testing"

func TestHashCoversEveryField(t *testing.T) {
	var prev Hash
	base := ComputeHash(prev, 3, 7, []byte("x"))
	prev2 := prev
	prev2[0] = 1
	for name, h := range map[string]Hash{
		"prev":    ComputeHash(prev2, 3, 7, []byte("x")),
		"term":    ComputeHash(prev, 4, 7, []byte("x")),
		"index":   ComputeHash(prev, 3, 8, []byte("x")),
		"payload": ComputeHash(prev, 3, 7, []byte("y")),
	} {
		if h == base {
			t.Errorf("changing %s did not change the hash", name)
		}
	}
	if ComputeHash(prev, 3, 7, []byte("x")) != base {
		t.Error("hash is not deterministic")
	}
}

func TestVerify(t *testing.T) {
	rehash := func(e *Entry) { e.Hash = ComputeHash(e.PrevHash, e.Term, e.Index, e.Data) }
	tests := []struct {
		name    string
		mutate  func(log []Entry) []Entry
		wantBad uint64 // 0 = valid
	}{
		{"valid", func(l []Entry) []Entry { return l }, 0},
		{"empty", func(l []Entry) []Entry { return nil }, 0},
		{"payload edited, hash stale", func(l []Entry) []Entry { l[2].Data = []byte("evil"); return l }, 3},
		{"payload edited and rehashed", func(l []Entry) []Entry {
			l[2].Data = []byte("evil")
			rehash(&l[2])
			return l
		}, 4}, // the next entry's PrevHash no longer matches
		{"term edited", func(l []Entry) []Entry { l[1].Term = 9; return l }, 2},
		{"entry deleted from the middle", func(l []Entry) []Entry { return append(l[:1], l[2:]...) }, 2},
		{"entries swapped", func(l []Entry) []Entry { l[1], l[2] = l[2], l[1]; return l }, 2},
		{"first entry not chained to genesis", func(l []Entry) []Entry { l[0].PrevHash[0] ^= 1; rehash(&l[0]); return l }, 1},
		{"tail edited", func(l []Entry) []Entry { l[4].Data = []byte("z"); return l }, 5},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Verify(tc.mutate(mkLog(1, 1, 2, 2, 3)))
			switch {
			case tc.wantBad == 0 && got != nil:
				t.Fatalf("unexpected error: %v", got)
			case tc.wantBad != 0 && got == nil:
				t.Fatal("tampering not detected")
			case got != nil && got.Index != tc.wantBad:
				t.Fatalf("first bad index = %d, want %d (%v)", got.Index, tc.wantBad, got)
			}
		})
	}
}

func TestNewRefusesTamperedLog(t *testing.T) {
	log := mkLog(1, 1, 2)
	log[1].Data = []byte("evil")
	_, err := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: zeroRand{}},
		Restored{Entries: log})
	te, ok := err.(*TamperError)
	if !ok || te.Index != 2 {
		t.Fatalf("New() error = %v, want TamperError at index 2", err)
	}
}

// A follower must reject, without changing its log, an AppendEntries whose
// entries do not verify.
func TestFollowerRejectsBrokenChain(t *testing.T) {
	good := mkLog(1, 1, 1)
	tests := []struct {
		name   string
		mutate func(es []Entry)
		prev   Hash
	}{
		{"payload tampered", func(es []Entry) { es[1].Data = []byte("evil") }, Hash{}},
		{"broken link", func(es []Entry) { es[1].PrevHash[0] ^= 1 }, Hash{}},
		{"wrong index", func(es []Entry) { es[2].Index = 9 }, Hash{}},
		{"wrong prev hash in message", func(es []Entry) {}, Hash{1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newTestNode(t, 2, 3, HardState{Term: 1})
			es := append([]Entry(nil), good...)
			tc.mutate(es)
			f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevHash: tc.prev, Entries: es, LeaderCommit: 3})
			rd := f.Ready()
			if len(rd.Messages) != 1 || rd.Messages[0].Success || !rd.Messages[0].ChainFault {
				t.Fatalf("want a chain-fault rejection, got %+v", rd.Messages)
			}
			if f.log.lastIndex() != 0 || f.commit != 0 || len(rd.Entries) != 0 {
				t.Fatalf("rejected batch changed state: last=%d commit=%d", f.log.lastIndex(), f.commit)
			}
			if f.Status().ChainRejects != 1 {
				t.Fatalf("ChainRejects = %d", f.Status().ChainRejects)
			}
		})
	}
}

// Same index and term but a different hash is something honest Raft nodes
// cannot produce. The follower must refuse, not "repair" by overwriting.
func TestFollowerRefusesSameTermDifferentHash(t *testing.T) {
	f := newTestNode(t, 2, 3, HardState{Term: 1}, 1, 1)
	forged := NewEntry(f.log.hash(1), 1, 2, []byte("forged"))
	f.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, PrevLogIndex: 1, PrevLogTerm: 1,
		PrevHash: f.log.hash(1), Entries: []Entry{forged}})
	m := drain(f)
	if len(m) != 1 || m[0].Success || !m[0].ChainFault {
		t.Fatalf("got %+v", m)
	}
	if f.log.hash(2) == forged.Hash {
		t.Fatal("follower overwrote its entry with a forged one")
	}
}
