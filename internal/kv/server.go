package kv

import (
	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// Server is the client-facing front of one replica: it turns a Request into a
// log entry, waits for it to be applied and answers with the state machine's
// reply. A reply therefore means "committed on a majority and fsynced there".
type Server struct {
	r     *raft.Raft
	rs    *rsm.Server
	store *Store
}

func NewServer(r *raft.Raft, rs *rsm.Server, store *Store) *Server {
	return &Server{r: r, rs: rs, store: store}
}

// HandleClient serves one request; reply is called once (or never, if this
// replica crashes first, in which case the client times out and retries).
// Reads are log entries too (SPEC D8): that is what makes Get linearizable
// without leases or ReadIndex.
func (s *Server) HandleClient(req *pb.Request, reply func(*pb.Response)) {
	st := s.r.Status()
	if raft.Mutant == "M9" && req.Op == pb.OpType_OP_GET && st.Role == raft.Leader {
		// mutant M9: answer a read from the local map at once. A deposed
		// leader that does not know it yet returns stale data.
		resp := s.store.Get(req.Key)
		resp.Seq = req.Seq
		reply(resp)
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

// Recv, Tick and Counters complete the replica.Service interface: the plain KV
// has no peer-to-peer messages or background work.
func (s *Server) Recv(from transport.Addr, env *pb.Envelope) {}
func (s *Server) Tick()                                      {}
func (s *Server) Counters() (configNum uint64, migrations int64) {
	return 0, 0
}
