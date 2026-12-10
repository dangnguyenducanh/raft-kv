// Package client is the event-driven client of the KV service (SPEC 5.7,
// section 8 of the Raft paper). A Clerk has one outstanding request at a time.
// It keeps trying until it gets an answer: after NOT_LEADER it goes to the
// leader the replica named (or to the next replica), and after a timeout it
// goes to another replica. All attempts of one request carry the same
// (client_id, seq), so the state machine executes it once.
//
// The Clerk never reads a clock or starts a goroutine: it asks its Env to send
// a message and to call it back after a delay, so the simulator can run it on
// virtual time and the production wrapper on real time.
package client

import (
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// Env is what a Clerk needs from its surroundings.
type Env interface {
	// Send passes req to replica server (0-based index) without waiting; the
	// answer, if any, comes back through Clerk.OnResponse. Messages may be lost.
	Send(server int, req *pb.Request)
	// After calls f once, d nanoseconds from now.
	After(d int64, f func())
}

const (
	// DefaultTimeout is how long an attempt waits for an answer, in ns.
	DefaultTimeout int64 = 1_000_000_000
	// retryDelay separates attempts after NOT_LEADER, so a cluster without a
	// leader is not hammered in a tight loop.
	retryDelay int64 = 30_000_000
)

type call struct {
	req     *pb.Request
	done    func(resp *pb.Response, attempts int)
	attempt int // attempts made so far; also identifies the live timeout
}

type Clerk struct {
	env     Env
	id      uint64
	seq     uint64
	servers int
	leader  int // replica to try first (a guess)
	rnd     *rand.Rand
	Timeout int64

	cur *call
}

func New(id uint64, servers int, env Env, rnd *rand.Rand) *Clerk {
	return &Clerk{env: env, id: id, servers: servers, rnd: rnd, leader: rnd.IntN(servers), Timeout: DefaultTimeout}
}

// Do starts a request (Op, Key, Value, Expect, Create of req are set by the
// caller; the Clerk fills in client_id and seq). done is called once, with the
// first definitive answer (OK, NO_KEY or CAS_FAILED) and the number of attempts
// it took. Do must not be called while a request is outstanding.
func (c *Clerk) Do(req *pb.Request, done func(resp *pb.Response, attempts int)) {
	if c.cur != nil {
		panic("client: one outstanding request at a time")
	}
	c.seq++
	req.ClientId, req.Seq = c.id, c.seq
	c.cur = &call{req: req, done: done}
	c.attempt()
}

func (c *Clerk) attempt() {
	cl := c.cur
	cl.attempt++
	n := cl.attempt
	c.env.Send(c.leader, cl.req)
	c.env.After(c.Timeout, func() {
		if c.cur == cl && cl.attempt == n { // no answer to attempt n: try another replica
			if c.servers > 1 {
				c.leader = (c.leader + 1 + c.rnd.IntN(c.servers-1)) % c.servers
			}
			c.attempt()
		}
	})
}

// OnResponse delivers an answer to the request with sequence number seq.
// Answers to older requests (late duplicates) are ignored.
func (c *Clerk) OnResponse(seq uint64, resp *pb.Response) {
	cl := c.cur
	if cl == nil || cl.req.Seq != seq {
		return
	}
	switch resp.Err {
	case pb.Err_OK, pb.Err_NO_KEY, pb.Err_CAS_FAILED:
		c.cur = nil
		cl.done(resp, cl.attempt)
	case pb.Err_NOT_LEADER:
		if resp.LeaderHint != 0 && int(resp.LeaderHint) <= c.servers {
			c.leader = int(resp.LeaderHint) - 1 // replica ids are 1-based
		} else {
			c.leader = (c.leader + 1) % c.servers
		}
		n := cl.attempt
		c.env.After(retryDelay, func() {
			if c.cur == cl && cl.attempt == n {
				c.attempt()
			}
		})
	}
	// STALE, TIMEOUT, WRONG_GROUP, NOT_READY: nothing to do for this service;
	// the timeout of the live attempt takes care of it.
}
