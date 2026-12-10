package sim

import (
	"fmt"
	"math/rand/v2"
	"sort"

	"github.com/anishathalye/porcupine"

	kvclient "github.com/dangnguyenducanh/raft-kv/internal/client"
	"github.com/dangnguyenducanh/raft-kv/internal/linz"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// kvLoad is the KV workload (step 2): 5-8 closed-loop clients, each a
// kvclient.Clerk, issue Get/Put/Append/CAS on a handful of keys while the
// nemesis runs. Every operation is recorded as (call time, return time, input,
// output) for Porcupine. Client-to-replica messages go through the same
// latency model as replica traffic and, in the lossy profiles, are dropped and
// duplicated too, so retries and duplicate deliveries really happen.
type kvLoad struct {
	s       *Sim
	rnd     *rand.Rand
	cnet    *rand.Rand // client link: loss and duplication
	keys    []string
	clients []*kvClient
	history []porcupine.Operation

	probe     *kvclient.Clerk
	probeDone bool
}

// doer is what a workload client needs from its clerk (the plain Clerk of one
// group, or the ShardClerk of the sharded store).
type doer interface {
	Do(req *pb.Request, done func(resp *pb.Response, attempts int))
}

type kvClient struct {
	l      *kvLoad
	id     uint64 // 1-based; the history's ClientId is id-1
	ck     doer
	rnd    *rand.Rand
	total  int
	issued int
	seen   map[string]string // last value of a key this client saw (CAS expectations)
}

// simEnv connects a Clerk to the simulated cluster.
type simEnv struct {
	l  *kvLoad
	ck func() *kvclient.Clerk
}

func (e *simEnv) After(d int64, f func()) { e.l.s.after(d, f) }

// link delivers f after one network latency, unless the link loses it;
// lossy profiles also duplicate.
func (l *kvLoad) link(f func()) {
	s := l.s
	if s.net.drop > 0 && l.cnet.Float64() < s.net.drop {
		s.stats.Drops++
		return
	}
	s.after(s.net.latency(), f)
	if s.net.dup > 0 && l.cnet.Float64() < s.net.dup {
		s.stats.Dups++
		s.after(s.net.latency(), f)
	}
}

func (e *simEnv) Send(server int, req *pb.Request) {
	l, seq, ck := e.l, req.Seq, e.ck()
	l.link(func() {
		n := l.s.nodes[server]
		n.event(func() {
			n.srv.HandleClient(req, func(resp *pb.Response) {
				l.link(func() { ck.OnResponse(seq, resp) })
			})
		})
	})
}

func (s *Sim) startKVWorkload() {
	l := &kvLoad{s: s, rnd: s.stream("workload"), cnet: s.stream("clientnet")}
	s.kl = l
	nk := 3 + l.rnd.IntN(3)
	for i := 0; i < nk; i++ {
		l.keys = append(l.keys, fmt.Sprintf("k%d", i))
	}
	nc := 5 + l.rnd.IntN(4)
	s.wl = &workload{s: s, done: map[uint64]Time{}, nclients: nc}
	for i := 0; i < nc; i++ {
		c := &kvClient{l: l, id: uint64(i + 1), rnd: s.stream(fmt.Sprintf("kvclient/%d", i+1)),
			total: 50 + l.rnd.IntN(40), seen: map[string]string{}}
		var ck *kvclient.Clerk
		ck = kvclient.New(1000+c.id, len(s.nodes), &simEnv{l: l, ck: func() *kvclient.Clerk { return ck }}, c.rnd)
		c.ck = ck
		l.clients = append(l.clients, c)
		s.at(2*Second+Time(c.rnd.Int64N(int64(500*Millisecond))), c.next)
	}
}

func (c *kvClient) next() {
	if c.issued >= c.total {
		return
	}
	c.issued++
	l, s := c.l, c.l.s
	key := l.keys[c.rnd.IntN(len(l.keys))]
	req := &pb.Request{Key: key}
	in := linz.Input{Key: key}
	tag := fmt.Sprintf("%d.%d", c.id, c.issued) // unique per operation: wrong orders show up
	switch r := c.rnd.IntN(100); {
	case r < 35:
		in.Kind, req.Op = linz.Get, pb.OpType_OP_GET
	case r < 60:
		in.Kind, req.Op = linz.Put, pb.OpType_OP_PUT
		in.Value = "p" + tag
	case r < 85:
		in.Kind, req.Op = linz.Append, pb.OpType_OP_APPEND
		in.Value = "a" + tag + ";"
	default:
		in.Kind, req.Op = linz.CAS, pb.OpType_OP_CAS
		in.Value, in.Create = "c"+tag, c.rnd.IntN(2) == 0
		in.Expect = c.seen[key]
		if c.rnd.IntN(4) == 0 {
			in.Expect = "nothing" // a CAS that must fail
		}
	}
	req.Value, req.Expect, req.Create = in.Value, in.Expect, in.Create
	call := s.now
	c.ck.Do(req, func(resp *pb.Response, attempts int) {
		out := linz.Output{Value: resp.Value, Found: resp.Found}
		switch resp.Err {
		case pb.Err_NO_KEY:
			out.Result = linz.NoKey
		case pb.Err_CAS_FAILED:
			out.Result = linz.CASFailed
		}
		l.history = append(l.history, porcupine.Operation{ClientId: int(c.id) - 1, Input: in, Call: call, Output: out, Return: s.now})
		l.account(call, s.now, attempts)
		switch in.Kind {
		case linz.Get:
			if out.Found {
				c.seen[key] = out.Value
			}
		case linz.Put:
			c.seen[key] = in.Value
		case linz.CAS:
			if out.Result == linz.OK {
				c.seen[key] = in.Value
			}
		}
		w := s.wl
		w.completed++
		s.stats.Completed++
		s.stats.KVOps++
		if c.issued >= c.total {
			w.finished++
			if w.finished == len(l.clients) {
				w.allDone = s.now
			}
			return
		}
		think := Time(c.rnd.Int64N(int64(800 * Millisecond)))
		s.after(think, c.next)
	})
}

// account counts retries and the ones that crossed a leader change (a new
// leader was elected between the first send and the answer): those are the
// operations on which exactly-once execution matters.
func (l *kvLoad) account(call, ret Time, attempts int) {
	if attempts <= 1 {
		return
	}
	s := l.s
	s.stats.KVRetried++
	lt := s.leaderTimes
	i := sort.Search(len(lt), func(i int) bool { return lt[i] > call })
	if i < len(lt) && lt[i] < ret {
		s.stats.KVRetryCross++
	}
}

// startProbe: one Put on a key no client uses, right after the final heal; it
// must be answered within 10 s (liveness). It is not part of the history.
func (l *kvLoad) startProbe() {
	s := l.s
	rnd := s.stream("probe")
	l.probe = kvclient.New(999, len(s.nodes), &simEnv{l: l, ck: func() *kvclient.Clerk { return l.probe }}, rnd)
	s.wl.probe = 1
	l.probe.Do(&pb.Request{Op: pb.OpType_OP_PUT, Key: "probe", Value: "x"}, func(*pb.Response, int) {
		s.wl.done[1] = s.now
	})
}
