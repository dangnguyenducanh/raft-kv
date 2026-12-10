package sim

import (
	"encoding/binary"
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// workload: closed-loop clients that propose opaque commands to the Raft group.
// (The KV clients of step 2 replace the payload and the retry rules; the
// plumbing, the liveness checks and the leader hints stay.)
//
// A client sends its current command to a node; a node that is not the leader
// answers with its idea of who is (a hint) or nothing; the client retries
// after a timeout. A command is "completed" the first time any node applies
// it. Retries may leave duplicates in the log: Raft itself does not dedup.
type workload struct {
	s       *Sim
	rnd     *rand.Rand
	clients []*client
	done    map[uint64]Time // command id -> first apply time
	probe   uint64          // id of the post-heal probe command
	probeC  *client
	probeAt Time

	nclients  int
	completed int
	finished  int // clients that issued all their commands and completed the last one
	allDone   Time
}

type client struct {
	id     uint64
	seq    uint64
	total  uint64
	target uint64 // node to try
	rnd    *rand.Rand
	cur    uint64 // id of the outstanding command, 0 if none
	gen    int    // bumped per attempt, stale timeouts check it
}

const clientTimeout = 600 * Millisecond

func cmdID(client, seq uint64) uint64 { return client<<32 | seq }

func (s *Sim) startWorkload() {
	w := &workload{s: s, rnd: s.stream("workload"), done: map[uint64]Time{}}
	s.wl = w
	nc := 5 + w.rnd.IntN(4)
	w.nclients = nc
	for i := 0; i < nc; i++ {
		c := &client{id: uint64(i + 1), total: 60 + uint64(w.rnd.IntN(50)), rnd: s.stream("client" + string(rune('A'+i)))}
		c.target = uint64(1 + c.rnd.IntN(len(s.nodes)))
		w.clients = append(w.clients, c)
		s.at(2*Second+Time(c.rnd.Int64N(int64(500*Millisecond))), func() { w.next(c) })
	}
}

func (w *workload) next(c *client) {
	if c.seq >= c.total {
		return
	}
	c.seq++
	c.cur = cmdID(c.id, c.seq)
	w.attempt(c)
}

func (w *workload) attempt(c *client) {
	s := w.s
	c.gen++
	gen, id := c.gen, c.cur
	data := make([]byte, 8+c.rnd.IntN(48))
	binary.BigEndian.PutUint64(data, id)
	target := c.target
	// client -> node over the same latency model as replica traffic
	s.after(s.net.latency(), func() {
		n := s.nodes[target-1]
		n.event(func() {
			if _, _, ok := n.r.Propose(data); ok {
				return
			}
			// not the leader: hint back to the client if we know one
			if lead := n.r.Status().Lead; lead != 0 {
				s.after(s.net.latency(), func() {
					if c.cur == id && c.gen == gen {
						c.target = lead
						w.attempt(c)
					}
				})
			}
		})
	})
	s.after(clientTimeout, func() {
		if c.cur == id && c.gen == gen { // no answer: try another node
			c.target = uint64(1 + c.rnd.IntN(len(s.nodes)))
			w.attempt(c)
		}
	})
}

// applied is called for every command entry a node applies.
func (w *workload) applied(n *node, e *pb.Entry) {
	if len(e.Data) < 8 {
		return
	}
	id := binary.BigEndian.Uint64(e.Data)
	if _, seen := w.done[id]; seen {
		return
	}
	s := w.s
	w.done[id] = s.now
	if id == w.probe && id != 0 {
		w.probeC.cur = 0 // stop retrying
		return
	}
	w.completed++
	s.stats.Completed++
	cl, seq := id>>32, id&0xffffffff
	if cl == 0 || int(cl) > len(w.clients) {
		return
	}
	c := w.clients[cl-1]
	if c.cur != id || c.seq != seq {
		return
	}
	c.cur = 0
	if c.seq >= c.total {
		w.finished++
		if w.finished == len(w.clients) {
			w.allDone = s.now
		}
		return
	}
	// reply travels back, think time, next command
	think := Time(c.rnd.Int64N(int64(800 * Millisecond)))
	s.after(s.net.latency()+think, func() { w.next(c) })
}

// startProbe issues one more command right after the final heal; it must
// complete within 10 s (liveness, section 5.5).
func (w *workload) startProbe() {
	s := w.s
	if s.kl != nil {
		s.kl.startProbe()
		return
	}
	c := &client{id: 0, rnd: s.stream("probe"), total: 1}
	c.target = uint64(1 + c.rnd.IntN(len(s.nodes)))
	w.probe = cmdID(0, 1)
	w.probeC = c
	c.cur = w.probe
	c.seq = 1
	w.probeAt = s.now
	w.attempt(c)
}
