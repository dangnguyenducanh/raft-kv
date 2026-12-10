package sim

import (
	"fmt"
	"runtime/debug"

	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/simstore"
)

// Run executes one simulated run and returns its result. It is a pure
// function of Params: same Params, same Result.TraceHash.
//
// Shape (SPEC 5.4): 2 s warm-up, 30 s of fault activity, then everything is
// healed and the run continues until all clients completed (liveness) or 60 s
// of virtual time passed.
func Run(p Params) (res Result) {
	defer func() {
		// A panic inside the core (a broken invariant it asserts itself) is a
		// failed run with its seed, not a dead test binary.
		if r := recover(); r != nil {
			res = Result{Params: p, Nodes: p.nodes(), Failure: &Failure{Class: "Panic", Msg: fmt.Sprintf("%v\n%s", r, debug.Stack())}}
		}
	}()
	if p.Sharded {
		return runSharded(p)
	}
	return run(p)
}

func run(p Params) Result {
	s := &Sim{seed: p.Seed, prof: p.Profile, hash: 14695981039346656037, snapBytes: p.SnapBytes, kvMode: p.KV}
	n := p.nodes()
	s.faultStart, s.faultEnd = 2*Second, 32*Second
	s.net = newNet(s, n)
	s.chk = newChecker(s, n)
	params := s.stream("params")
	snapEvery := uint64(0)
	if p.Seed%5 != 0 && !p.KV { // KV replicas compact by log size (rsm), not by count
		snapEvery = 8 + uint64(params.IntN(33))
	}
	// Small batches are a deliberate stress: with one entry per AppendEntries the
	// follower acknowledges an old-term entry before the leader's no-op is
	// replicated, which is the interleaving Figure 8 of the paper is about.
	maxEntries := []int{1, 2, 3, 5, 256, 256}[params.IntN(6)]
	if p.Profile == Figure8 {
		maxEntries = 1
	}
	for i := 0; i < n; i++ {
		s.nodes = append(s.nodes, &node{
			s: s, id: uint64(i + 1), store: simstore.New(), rate: 1,
			rnd:   s.stream(fmt.Sprintf("node/%d", i+1)),
			votes: map[uint64]uint64{}, acks: map[uint64]uint64{}, snapEvery: snapEvery, maxEntries: maxEntries,
		})
	}
	s.startFaults()
	for _, nd := range s.nodes {
		s.startNode(nd)
	}
	if p.KV {
		s.startKVWorkload()
	} else {
		s.startWorkload()
	}

	s.at(s.faultEnd, func() {
		s.heal()
		s.wl.startProbe()
		healAt := s.now
		var poll func()
		poll = func() {
			if s.stop {
				return
			}
			w := s.wl
			if t, ok := w.done[w.probe]; (!ok && s.now > healAt+10*Second) || (ok && t > healAt+10*Second) {
				s.violate("Liveness", "no write committed within 10 s after all faults healed")
				return
			}
			if w.allDone != 0 && s.now >= max(w.allDone, healAt)+5*Second {
				s.finalChecks()
				s.stop = true
				return
			}
			if s.now >= healAt+60*Second {
				s.violate("Liveness", "after 60 s of healthy cluster only %d of %d clients finished", w.finished, w.nclients)
				return
			}
			s.after(500*Millisecond, poll)
		}
		poll()
	})
	s.run(s.faultEnd + 120*Second)

	res := Result{Params: p, Nodes: n, Failure: s.fail, TraceHash: s.hash, VirtualMs: s.now / Millisecond}
	c := s.chk
	for _, nd := range s.nodes {
		st := nd.carry
		if nd.up {
			cur := nd.r.Status()
			st.Elections += cur.Elections
			st.SnapsSent += cur.SnapsSent
			st.SnapsInst += cur.SnapsInst
			st.Compactions += cur.Compactions
		}
		s.stats.Elections += st.Elections
		s.stats.SnapsSent += st.SnapsSent
		s.stats.SnapsInst += st.SnapsInst
		s.stats.Compactions += st.Compactions
	}
	_ = c
	if s.kl != nil {
		res.History, res.Keys = s.kl.history, len(s.kl.keys)
	}
	res.Stats = s.stats
	if s.fail != nil {
		res.Trace = s.stateDump() + "\n" + s.TraceTail()
	}
	return res
}

// finalChecks: with all faults healed and all clients done, every node is up,
// there is a leader, and all state machines converged to the same state.
func (s *Sim) finalChecks() {
	leaders := 0
	var maxApplied uint64
	for _, nd := range s.nodes {
		if !nd.up {
			s.violate("Liveness", "node %d is still down after heal", nd.id)
			return
		}
		if nd.r.Status().Role == raft.Leader {
			leaders++
		}
		maxApplied = max(maxApplied, nd.applied)
	}
	if leaders == 0 {
		s.violate("Liveness", "no leader at the end of a healthy run")
		return
	}
	var hash uint64
	if s.kl != nil && len(s.kl.history) != s.stats.KVOps {
		s.violate("Liveness", "history has %d operations but %d completed", len(s.kl.history), s.stats.KVOps)
		return
	}
	for i, nd := range s.nodes {
		if nd.applied != maxApplied {
			s.violate("Liveness", "node %d applied only %d of %d entries 5 s after all clients finished", nd.id, nd.applied, maxApplied)
			return
		}
		if i == 0 {
			hash = nd.appHash
		} else if nd.appHash != hash {
			s.violate("StateMachineSafety", "state machines differ at index %d (node %d vs node 1)", maxApplied, nd.id)
			return
		}
		if nd.kv != nil && nd.kv.Digest() != s.nodes[0].kv.Digest() {
			s.violate("StateMachineSafety", "key-value stores of node %d and node 1 differ although both applied %d entries", nd.id, maxApplied)
			return
		}
	}
	s.flt.finalCatchupCheck()
}
