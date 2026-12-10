// Package faulty wraps a Transport (and its Handler) so that real-process
// tests can cut links and slow them down without root or iptables: a link is
// blocked per direction, which allows symmetric partitions and one-way cuts.
// It is controlled at run time (the Admin RPC of step 3 calls these methods).
package faulty

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type Net struct {
	inner transport.Transport

	mu       sync.Mutex
	blockOut map[transport.Addr]bool
	blockIn  map[transport.Addr]bool
	delay    map[transport.Addr]time.Duration

	DroppedOut atomic.Int64
	DroppedIn  atomic.Int64
}

func Wrap(inner transport.Transport) *Net {
	return &Net{
		inner:    inner,
		blockOut: map[transport.Addr]bool{},
		blockIn:  map[transport.Addr]bool{},
		delay:    map[transport.Addr]time.Duration{},
	}
}

// Block cuts the link to/from peer: out stops our sends to it, in discards what
// it sends us.
func (n *Net) Block(peer transport.Addr, out, in bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blockOut[peer], n.blockIn[peer] = out, in
}

// SetDelay adds a fixed delay to everything sent to peer (0 removes it).
func (n *Net) SetDelay(peer transport.Addr, d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay[peer] = d
}

// Heal removes every block and delay.
func (n *Net) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.blockOut)
	clear(n.blockIn)
	clear(n.delay)
}

func (n *Net) Send(to transport.Addr, env *pb.Envelope) {
	n.mu.Lock()
	blocked, d := n.blockOut[to], n.delay[to]
	n.mu.Unlock()
	if blocked {
		n.DroppedOut.Add(1)
		return
	}
	if d > 0 {
		time.AfterFunc(d, func() { n.inner.Send(to, env) })
		return
	}
	n.inner.Send(to, env)
}

// Filter wraps the receive callback.
func (n *Net) Filter(h transport.Handler) transport.Handler {
	return func(from transport.Addr, env *pb.Envelope) {
		n.mu.Lock()
		blocked := n.blockIn[from]
		n.mu.Unlock()
		if blocked {
			n.DroppedIn.Add(1)
			return
		}
		h(from, env)
	}
}
