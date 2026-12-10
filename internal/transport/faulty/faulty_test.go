package faulty

import (
	"sync"
	"testing"
	"time"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type recorder struct {
	mu   sync.Mutex
	sent []transport.Addr
}

func (r *recorder) Send(to transport.Addr, _ *pb.Envelope) {
	r.mu.Lock()
	r.sent = append(r.sent, to)
	r.mu.Unlock()
}
func (r *recorder) n() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.sent) }

func TestBlockOneWayAndHeal(t *testing.T) {
	rec := &recorder{}
	n := Wrap(rec)
	got := 0
	h := n.Filter(func(transport.Addr, *pb.Envelope) { got++ })

	n.Block("g0/n2", true, false) // we cannot send to 2, but still hear from it
	n.Send("g0/n2", &pb.Envelope{})
	n.Send("g0/n3", &pb.Envelope{})
	h("g0/n2", &pb.Envelope{})
	if rec.n() != 1 || got != 1 {
		t.Fatalf("one-way cut: sent=%d received=%d, want 1 and 1", rec.n(), got)
	}

	n.Block("g0/n3", false, true) // now also deaf to 3
	h("g0/n3", &pb.Envelope{})
	if got != 1 {
		t.Fatal("inbound block let a message through")
	}

	n.Heal()
	n.Send("g0/n2", &pb.Envelope{})
	h("g0/n3", &pb.Envelope{})
	if rec.n() != 2 || got != 2 {
		t.Fatalf("after heal: sent=%d received=%d", rec.n(), got)
	}
}

func TestDelay(t *testing.T) {
	rec := &recorder{}
	n := Wrap(rec)
	n.SetDelay("g0/n2", 50*time.Millisecond)
	n.Send("g0/n2", &pb.Envelope{})
	if rec.n() != 0 {
		t.Fatal("delayed message arrived immediately")
	}
	time.Sleep(150 * time.Millisecond)
	if rec.n() != 1 {
		t.Fatal("delayed message never arrived")
	}
}
