package grpcnet_test

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/wal"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
	"github.com/dangnguyenducanh/raft-kv/internal/transport/grpcnet"
)

// node is the smallest possible production host: one goroutine owns the Raft
// core, everything else talks to it through channels (the real host of step 3
// is the same loop with more features).
type node struct {
	id   uint64
	r    *raft.Raft
	wal  *wal.WAL
	net  *grpcnet.Net
	in   chan *pb.Message
	ops  chan func()
	stop chan struct{}
	done chan struct{}

	mu      sync.Mutex
	applied []*pb.Entry
}

func (n *node) loop() {
	defer close(n.done)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-tick.C:
			n.r.Tick()
		case m := <-n.in:
			n.r.Step(m)
		case f := <-n.ops:
			f()
		}
		for { // drain what else is queued, then one Ready covers the batch
			select {
			case m := <-n.in:
				n.r.Step(m)
				continue
			default:
			}
			break
		}
		for {
			rd, ok := n.r.Ready()
			if !ok {
				break
			}
			for _, m := range rd.Messages {
				n.net.Send(transport.AddrOf(0, m.To), &pb.Envelope{Group: 0, From: n.id, To: m.To, Body: &pb.Envelope_Raft{Raft: m}})
			}
			n.mu.Lock()
			for _, e := range rd.Committed {
				if e.Type == pb.EntryType_ENTRY_COMMAND {
					n.applied = append(n.applied, e)
				}
			}
			n.mu.Unlock()
			n.r.Advance(rd)
		}
	}
}

func (n *node) call(f func()) {
	d := make(chan struct{})
	n.ops <- func() { f(); close(d) }
	<-d
}

func (n *node) appliedSnapshot() []*pb.Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]*pb.Entry(nil), n.applied...)
}

func startCluster(t *testing.T, size int) []*node {
	t.Helper()
	ids := make([]uint64, size)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	nodes := make([]*node, size)
	for i, id := range ids {
		w, err := wal.Open(filepath.Join(t.TempDir(), fmt.Sprint(id)), wal.Options{})
		if err != nil {
			t.Fatal(err)
		}
		r, err := raft.New(raft.Config{
			ID: id, Peers: ids, ElectionTicks: [2]int{30, 60}, HeartbeatTicks: 5,
			Rand: rand.New(rand.NewPCG(7, id)), Storage: w,
		})
		if err != nil {
			t.Fatal(err)
		}
		n := &node{id: id, r: r, wal: w, in: make(chan *pb.Message, 4096), ops: make(chan func()),
			stop: make(chan struct{}), done: make(chan struct{})}
		n.net, err = grpcnet.New(transport.AddrOf(0, id), "127.0.0.1:0", nil, func(_ transport.Addr, env *pb.Envelope) {
			if m := env.GetRaft(); m != nil {
				select {
				case n.in <- m:
				default: // mailbox full: drop, like the network would
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
	}
	for _, a := range nodes {
		for _, b := range nodes {
			if a != b {
				a.net.AddPeer(transport.AddrOf(0, b.id), b.net.ListenAddr())
			}
		}
	}
	for _, n := range nodes {
		go n.loop()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			close(n.stop)
			<-n.done
			n.net.Close()
			n.wal.Close()
		}
	})
	return nodes
}

func leader(nodes []*node) *node {
	for _, n := range nodes {
		var role raft.Role
		n.call(func() { role = n.r.Status().Role })
		if role == raft.Leader {
			return n
		}
	}
	return nil
}

func TestThreeNodeClusterElectsAndReplicates1000(t *testing.T) {
	nodes := startCluster(t, 3)
	start := time.Now()
	var l *node
	for l == nil && time.Since(start) < 3*time.Second {
		time.Sleep(10 * time.Millisecond)
		l = leader(nodes)
	}
	if l == nil {
		t.Fatal("no leader within 3 s")
	}
	t.Logf("leader %d elected after %v", l.id, time.Since(start).Round(time.Millisecond))

	const total = 1000
	has := func(applied []*pb.Entry) map[string]bool {
		m := map[string]bool{}
		for _, e := range applied {
			m[string(e.Data)] = true
		}
		return m
	}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		l = leader(nodes)
		if l != nil {
			done := has(l.appliedSnapshot())
			l.call(func() {
				for i := 0; i < total; i++ {
					if k := fmt.Sprintf("cmd-%d", i); !done[k] {
						l.r.Propose([]byte(k))
					}
				}
			})
		}
		time.Sleep(300 * time.Millisecond)
		all := true
		for _, n := range nodes {
			if len(has(n.appliedSnapshot())) < total {
				all = false
			}
		}
		if all {
			break
		}
	}
	// logs agree entry by entry
	ref := nodes[0].appliedSnapshot()
	for _, n := range nodes {
		a := n.appliedSnapshot()
		if len(has(a)) != total {
			t.Fatalf("node %d applied only %d distinct commands", n.id, len(has(a)))
		}
		for i := 0; i < min(len(a), len(ref)); i++ {
			if a[i].Index != ref[i].Index || a[i].Term != ref[i].Term || string(a[i].Data) != string(ref[i].Data) {
				t.Fatalf("node %d differs from node 1 at position %d", n.id, i)
			}
		}
	}
	t.Logf("1000 commands replicated; node 1 applied %d entries, %d fsync batches on the leader WAL", len(ref), l.wal.Syncs)
}
