package kv

import (
	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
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
		reply(s.store.Get(req.Key))
		return
	}
	cmd, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		panic(err)
	}
	s.rs.Submit(cmd, func(res []byte, e rsm.Err) {
		if e != rsm.OK {
			reply(&pb.Response{Err: pb.Err_NOT_LEADER, LeaderHint: s.r.Status().Lead})
			return
		}
		var resp pb.Response
		if err := proto.Unmarshal(res, &resp); err != nil {
			panic(err)
		}
		reply(&resp)
	})
}
