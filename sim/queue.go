package sim

import (
	"container/heap"

	"github.com/tejalgoyal2/chainlog/raft"
)

// Time is virtual time in milliseconds.
type Time int64

type evKind uint8

const (
	evTick    evKind = iota + 1 // a node's clock fires
	evDeliver                   // a message arrives
	evClient                    // a client starts its next attempt
	evChaos                     // the fault injector acts
	evRestart                   // a crashed node comes back
	evHeal                      // faults stop; the cluster must converge
	evCheck                     // convergence poll after healing
	evCrash                     // a targeted crash fires
	evTamper                    // test hook: silently corrupt a node's persisted log
	evRequest                   // a client request reaches a node
	evReply                     // a node's answer reaches a client
	evTimeout                   // a client gives up waiting for an answer
	evSettle                    // a node finishes a batch of client proposals
	evFetch                     // a snapshot transfer request reaches the node holding the entries
	evChunk                     // a chunk of store entries reaches the node installing a snapshot
	evInstall                   // a node whose store now holds a snapshot's entries tells its raft node
	evOutage                    // Config.OutageNode goes down
)

// event is one scheduled occurrence. Events with equal time run in the order
// they were scheduled (seq), so ties never depend on heap internals.
type event struct {
	at    Time
	seq   uint64
	kind  evKind
	node  int
	epoch int // incarnation of node the event belongs to
	arg   int // evCrash: how long the node stays down (ms), 0 for the default
	msg   raft.Message
	req   int   // evRequest, evReply, evTimeout: index into cluster.reqs
	rep   reply // evReply: what the node answered
	// Snapshot transfer. evFetch: node is the source, from the requester and
	// lo the first index wanted. evChunk: node is the requester and chunk what
	// the source sent. msg is the MsgSnap the transfer is for.
	from  int
	lo    uint64
	chunk []raft.Entry
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	*q = old[:n-1]
	return e
}

func (q *eventQueue) push(e *event) { heap.Push(q, e) }
func (q *eventQueue) pop() *event   { return heap.Pop(q).(*event) }
