package shardkv

import (
	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// bgTicks is how often (in Raft ticks, 10 ms each) the leader repeats its
// background requests: polling the controller, fetching shards, asking old
// owners to delete. 5 ticks = 50 ms.
const bgTicks = 5

// Server is one replica of a sharded group: the client front, and the
// leader-only background work of SPEC 5.10 (rules 1, 3 and 4).
type Server struct {
	r    *raft.Raft
	rs   *rsm.Server
	sm   *SM
	tr   transport.Transport
	gid  uint32
	self uint64 // this replica's id inside the group

	ctrl  []transport.Addr // replicas of the controller group
	ticks int
	rr    int // round robin over the servers of the other group
}

func NewServer(r *raft.Raft, rs *rsm.Server, sm *SM, tr transport.Transport, gid uint32, self uint64, ctrl []transport.Addr) *Server {
	return &Server{r: r, rs: rs, sm: sm, tr: tr, gid: gid, self: self, ctrl: ctrl}
}

func (s *Server) isLeader() bool { return s.r.Status().Role == raft.Leader }

func (s *Server) send(to transport.Addr, env *pb.Envelope) {
	env.Group, env.From = s.gid, s.self
	s.tr.Send(to, env)
}

// HandleClient serves one key request. The leader answers WRONG_GROUP and
// NOT_READY itself, without writing to the log, when its own state already
// says the request cannot run; otherwise the request becomes a log entry and
// the state machine decides again at apply time (the leader's view may be
// behind, the committed order is what counts).
func (s *Server) HandleClient(req *pb.Request, reply func(*pb.Response)) {
	if s.isLeader() {
		switch s.sm.State(shardctrler.KeyShard(req.Key)) {
		case Pulling:
			reply(&pb.Response{Err: pb.Err_NOT_READY, Seq: req.Seq})
			return
		case Invalid, BePulling:
			reply(&pb.Response{Err: pb.Err_WRONG_GROUP, Seq: req.Seq})
			return
		}
	}
	s.rs.Submit(ClientCmd(req), func(res []byte, e rsm.Err) {
		if e != rsm.OK {
			reply(&pb.Response{Err: pb.Err_NOT_LEADER, LeaderHint: s.r.Status().Lead, Seq: req.Seq})
			return
		}
		var resp pb.Response
		if err := proto.Unmarshal(res, &resp); err != nil {
			panic(err)
		}
		resp.Seq = req.Seq
		reply(&resp)
	})
}

func (s *Server) propose(b *pb.ShardCmd) {
	s.rs.Submit(marshal(b), func([]byte, rsm.Err) {})
}

// Tick runs the leader's background work every bgTicks ticks.
func (s *Server) Tick() {
	s.ticks++
	if s.ticks%bgTicks != 0 || !s.isLeader() {
		return
	}
	s.rr++
	cur, prev := s.sm.cur, s.sm.prev
	// Rule 1: ask for the next configuration only when no migration is running.
	if s.sm.Stable() && len(s.ctrl) > 0 {
		s.send(s.ctrl[s.rr%len(s.ctrl)], &pb.Envelope{Body: &pb.Envelope_Client{Client: &pb.Request{
			Op: pb.OpType_OP_QUERY_LOCAL, Num: int64(cur.Num + 1)}}})
	}
	for i := 0; i < NShards; i++ {
		switch s.sm.shards[i].state {
		case Pulling: // rule 3: ask the previous owner for the data
			if to, ok := s.peerOf(prev, prev.Shards[i]); ok {
				s.send(to, &pb.Envelope{Body: &pb.Envelope_FetchShard{FetchShard: &pb.FetchShard{CfgNum: cur.Num, Shard: uint32(i)}}})
			}
		case GCing: // rule 4: ask the previous owner to drop its copy
			if to, ok := s.peerOf(prev, prev.Shards[i]); ok {
				s.send(to, &pb.Envelope{Body: &pb.Envelope_DeleteShard{DeleteShard: &pb.DeleteShard{CfgNum: cur.Num, Shard: uint32(i)}}})
			}
		}
	}
}

// peerOf picks the next server of group gid in config c (round robin).
func (s *Server) peerOf(c *pb.Config, gid uint64) (transport.Addr, bool) {
	srv := shardctrler.ServersOf(c, gid)
	if len(srv) == 0 {
		return "", false
	}
	return transport.Addr(srv[s.rr%len(srv)]), true
}

// Recv handles the envelopes that are neither Raft messages nor client
// requests: answers of the controller and the shard migration messages.
func (s *Server) Recv(from transport.Addr, env *pb.Envelope) {
	switch b := env.Body.(type) {
	case *pb.Envelope_ClientResp: // the controller's answer to our Query
		cfg := b.ClientResp.Config
		if cfg != nil && s.isLeader() && cfg.Num == s.sm.cur.Num+1 && s.sm.Stable() {
			s.propose(&pb.ShardCmd{Body: &pb.ShardCmd_Reconfig{Reconfig: cfg}})
		}
	case *pb.Envelope_FetchShard: // we are (hopefully) the old owner
		q := b.FetchShard
		resp := &pb.FetchShardResp{CfgNum: q.CfgNum, Shard: q.Shard, Err: pb.Err_NOT_READY}
		if d, ss, ok := s.sm.Fetch(q.CfgNum, int(q.Shard)); ok {
			resp.Err, resp.Data, resp.Sessions = pb.Err_OK, d, ss
		}
		s.send(from, &pb.Envelope{Body: &pb.Envelope_FetchShardResp{FetchShardResp: resp}})
	case *pb.Envelope_FetchShardResp: // we are the new owner
		r := b.FetchShardResp
		if r.Err == pb.Err_OK && s.isLeader() && r.CfgNum == s.sm.cur.Num && int(r.Shard) < NShards && s.sm.shards[r.Shard].state == Pulling {
			s.propose(&pb.ShardCmd{Body: &pb.ShardCmd_Install{Install: &pb.InstallShard{
				CfgNum: r.CfgNum, Shard: r.Shard, Data: r.Data, Sessions: r.Sessions}}})
		}
	case *pb.Envelope_DeleteShard: // we are the old owner
		q := b.DeleteShard
		if !s.isLeader() {
			return
		}
		s.rs.Submit(marshal(&pb.ShardCmd{Body: &pb.ShardCmd_Delete{Delete: q}}), func(res []byte, e rsm.Err) {
			var r pb.Response
			if e == rsm.OK && proto.Unmarshal(res, &r) == nil && r.Err == pb.Err_OK {
				s.send(from, &pb.Envelope{Body: &pb.Envelope_DeleteShardResp{DeleteShardResp: &pb.DeleteShardResp{
					Err: pb.Err_OK, CfgNum: q.CfgNum, Shard: q.Shard}}})
			}
		})
	case *pb.Envelope_DeleteShardResp: // we are the new owner: the old copy is gone
		r := b.DeleteShardResp
		if r.Err == pb.Err_OK && s.isLeader() && r.CfgNum == s.sm.cur.Num && int(r.Shard) < NShards && s.sm.shards[r.Shard].state == GCing {
			s.propose(&pb.ShardCmd{Body: &pb.ShardCmd_ConfirmGc{ConfirmGc: &pb.DeleteShard{CfgNum: r.CfgNum, Shard: r.Shard}}})
		}
	}
}

// Counters reports the current configuration number and the shards installed
// so far (status endpoint).
func (s *Server) Counters() (configNum uint64, migrations int64) {
	return s.sm.cur.Num, int64(s.sm.Migrations)
}
