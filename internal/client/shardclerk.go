package client

import (
	"fmt"
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// ShardEnv is what a ShardClerk needs from its surroundings. Servers are
// addressed by name ("g<group>/n<id>").
type ShardEnv interface {
	Send(to string, req *pb.Request)
	After(d int64, f func())
}

// querySeqBase keeps the sequence numbers of controller queries apart from the
// numbers of key requests: both come back through OnResponse and are told
// apart by number.
const querySeqBase = 1 << 62

// ShardClerk is the event-driven client of the sharded store. It keeps a copy
// of the configuration, sends each request to a server of the group that owns
// the key's shard, and refreshes the configuration from the controller when a
// group answers WRONG_GROUP (or when it has none yet). Like Clerk, all
// attempts of one request carry the same (client_id, seq), so a request that
// is executed at the old owner and retried at the new one runs once, because
// the session table travels with the shard.
type ShardClerk struct {
	env     ShardEnv
	id      uint64
	seq     uint64
	ctrl    []string
	ctrlAt  int
	rnd     *rand.Rand
	Timeout int64

	cfg    *pb.Config
	leader map[uint64]int // group -> index of the server to try first

	qseq    uint64
	qOut    bool // a configuration query is outstanding
	qTimers int

	cur *call
}

func NewShardClerk(id uint64, ctrl []string, env ShardEnv, rnd *rand.Rand) *ShardClerk {
	return &ShardClerk{env: env, id: id, ctrl: ctrl, rnd: rnd, Timeout: DefaultTimeout, leader: map[uint64]int{},
		qseq: querySeqBase, ctrlAt: rnd.IntN(len(ctrl))}
}

// Config is the clerk's current view (nil before the first answer).
func (c *ShardClerk) Config() *pb.Config { return c.cfg }

// Do starts a request; see Clerk.Do.
func (c *ShardClerk) Do(req *pb.Request, done func(resp *pb.Response, attempts int)) {
	if c.cur != nil {
		panic("client: one outstanding request at a time")
	}
	c.seq++
	req.ClientId, req.Seq = c.id, c.seq
	c.cur = &call{req: req, done: done}
	c.attempt()
}

func (c *ShardClerk) servers(req *pb.Request) (gid uint64, srv []string) {
	if c.cfg == nil {
		return 0, nil
	}
	gid = c.cfg.Shards[shardctrler.KeyShard(req.Key)]
	return gid, shardctrler.ServersOf(c.cfg, gid)
}

func (c *ShardClerk) attempt() {
	cl := c.cur
	gid, srv := c.servers(cl.req)
	if len(srv) == 0 { // no configuration yet, or the shard has no group: ask the controller
		c.refresh()
		cl.attempt++
		n := cl.attempt
		c.env.After(retryDelay, func() {
			if c.cur == cl && cl.attempt == n {
				c.attempt()
			}
		})
		return
	}
	cl.attempt++
	n := cl.attempt
	c.env.Send(srv[c.leader[gid]%len(srv)], cl.req)
	c.env.After(c.Timeout, func() {
		if c.cur == cl && cl.attempt == n { // no answer: next server
			c.leader[gid] = (c.leader[gid] + 1 + c.rnd.IntN(len(srv))) % len(srv)
			c.attempt()
		}
	})
}

// refresh asks the controller for the latest configuration (one query at a time).
func (c *ShardClerk) refresh() {
	if c.qOut {
		return
	}
	c.qOut = true
	c.qseq++
	// Any controller replica may answer; rotate, so a replica that is cut off
	// and serves an old configuration cannot keep us on a stale view.
	c.ctrlAt = (c.ctrlAt + 1) % len(c.ctrl)
	c.queryOnce()
}

func (c *ShardClerk) queryOnce() {
	seq := c.qseq
	c.env.Send(c.ctrl[c.ctrlAt], &pb.Request{ClientId: c.id, Seq: seq, Op: pb.OpType_OP_QUERY_LOCAL, Num: -1})
	c.env.After(c.Timeout, func() {
		if c.qOut && c.qseq == seq { // no answer: another controller replica
			c.ctrlAt = (c.ctrlAt + 1) % len(c.ctrl)
			c.queryOnce()
		}
	})
}

// OnResponse delivers an answer (to a key request or to a configuration query).
func (c *ShardClerk) OnResponse(seq uint64, resp *pb.Response) {
	if seq >= querySeqBase {
		c.onQuery(seq, resp)
		return
	}
	cl := c.cur
	if cl == nil || cl.req.Seq != seq {
		return
	}
	gid, srv := c.servers(cl.req)
	n := cl.attempt
	switch resp.Err {
	case pb.Err_OK, pb.Err_NO_KEY, pb.Err_CAS_FAILED:
		c.cur = nil
		cl.done(resp, cl.attempt)
	case pb.Err_NOT_LEADER:
		c.leader[gid] = c.hint(gid, srv, resp.LeaderHint)
		c.env.After(retryDelay, func() {
			if c.cur == cl && cl.attempt == n {
				c.attempt()
			}
		})
	case pb.Err_WRONG_GROUP:
		// our configuration is stale (or the group's is): refresh, then retry
		c.refresh()
		c.env.After(retryDelay, func() {
			if c.cur == cl && cl.attempt == n {
				c.attempt()
			}
		})
	case pb.Err_NOT_READY: // the shard is moving: the data is not here yet
		c.env.After(2*retryDelay, func() {
			if c.cur == cl && cl.attempt == n {
				c.attempt()
			}
		})
	}
}

func (c *ShardClerk) onQuery(seq uint64, resp *pb.Response) {
	if !c.qOut || seq != c.qseq {
		return
	}
	switch {
	case resp.Config != nil:
		c.qOut = false
		if c.cfg == nil || resp.Config.Num >= c.cfg.Num {
			c.cfg = resp.Config
		}
	case resp.Err == pb.Err_NOT_LEADER:
		c.ctrlAt = (c.ctrlAt + 1) % len(c.ctrl)
		if resp.LeaderHint != 0 {
			for i, a := range c.ctrl {
				if a == string(transport.AddrOf(groupOf(a), resp.LeaderHint)) {
					c.ctrlAt = i
				}
			}
		}
		qs := c.qseq
		c.env.After(retryDelay, func() {
			if c.qOut && c.qseq == qs {
				c.queryOnce()
			}
		})
	}
}

// hint turns a leader id into an index into srv (a guess is fine: a wrong one
// costs one more round trip).
func (c *ShardClerk) hint(gid uint64, srv []string, lead uint64) int {
	for i, a := range srv {
		if lead != 0 && a == string(transport.AddrOf(uint32(gid), lead)) {
			return i
		}
	}
	return (c.leader[gid] + 1) % max(1, len(srv))
}

// groupOf parses the group number out of "g<group>/n<id>" (0 if malformed).
func groupOf(a string) uint32 {
	var g, n uint32
	if _, err := sscan(a, &g, &n); err != nil {
		return 0
	}
	return g
}

func sscan(a string, g, n *uint32) (int, error) { return fmt.Sscanf(a, "g%d/n%d", g, n) }
