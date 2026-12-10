package shardctrler

import (
	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// Server is the client-facing front of one controller replica. Join, Leave,
// Move and Query all go through the Raft log, so a Query that returns
// configuration n is ordered with every Join/Leave/Move (linearizable).
type Server struct {
	r     *raft.Raft
	rs    *rsm.Server
	Store *Store
}

func NewServer(r *raft.Raft, rs *rsm.Server, st *Store) *Server {
	return &Server{r: r, rs: rs, Store: st}
}

func (s *Server) HandleClient(req *pb.Request, reply func(*pb.Response)) {
	if req.Op == pb.OpType_OP_QUERY_LOCAL {
		// A configuration, once created, never changes, and a replica only holds
		// committed ones, so any replica may answer from its own copy. A lagging
		// replica returns an older configuration, which the caller treats as
		// "nothing new yet". The sharded servers poll this way every 50 ms
		// without writing to the log.
		reply(&pb.Response{Config: s.Store.Config(req.Num), Seq: req.Seq})
		return
	}
	cmd, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		panic(err)
	}
	s.rs.Submit(cmd, func(res []byte, e rsm.Err) {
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

// Recv and Tick: the controller only answers clients.
func (s *Server) Recv(from transport.Addr, env *pb.Envelope) {}
func (s *Server) Tick()                                      {}
func (s *Server) Counters() (configNum uint64, migrations int64) {
	return s.Store.Latest().Num, 0
}
