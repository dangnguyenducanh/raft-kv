// Package host is the production runtime of one replica: an OS-level wrapper
// around replica.Replica. One goroutine owns the replica (so the protocol code
// stays single-threaded, exactly as in the simulator); everything else talks to
// it through a mailbox channel: the real ticker, messages from peers (gRPC
// streams), client requests (unary gRPC) and admin calls.
//
// The loop is: wait for an event, drain whatever else is queued (up to a
// batch limit), then run Ready/Release until nothing is left. One fsync then
// covers every proposal and acknowledgement of the batch (group commit).
package host

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/replica"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/wal"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
	"github.com/dangnguyenducanh/raft-kv/internal/transport/faulty"
	"github.com/dangnguyenducanh/raft-kv/internal/transport/grpcnet"
)

type Options struct {
	Kind  replica.Kind
	Group uint32
	ID    uint64
	// Book maps every replica of every group to its host:port. The replicas of
	// this group are the entries with Group's number; the others are reachable
	// for shard migration and controller queries.
	Book          map[transport.Addr]string
	Ctrl          []transport.Addr // controller replicas (sharded groups)
	Dir           string           // data directory of this replica
	NoFsync       bool             // benchmarks only: skip every fsync (unsafe)
	SnapBytes     int              // log size that triggers a snapshot (default 1 MiB)
	Admin         bool             // serve the fault-injection service
	Seed          uint64           // election timeouts: 0 = time based
	TickEvery     time.Duration    // default 10 ms (SPEC D14)
	ElectionTicks [2]int           // default [30, 60)
}

type Host struct {
	opt  Options
	self transport.Addr
	rep  *replica.Replica
	wal  *wal.WAL
	net  *grpcnet.Net
	fnet *faulty.Net
	raw  atomic.Pointer[grpcnet.Net]

	mail chan func()
	quit chan struct{}
	done chan struct{}

	Dropped atomic.Int64 // inbound envelopes dropped because the mailbox was full

	pb.UnimplementedClientServer
	pb.UnimplementedAdminServer
}

const (
	mailboxLen = 16384
	batchLimit = 512
)

// rawSender forwards to the gRPC transport once it exists.
type rawSender struct{ h *Host }

func (r rawSender) Send(to transport.Addr, env *pb.Envelope) {
	if n := r.h.raw.Load(); n != nil {
		n.Send(to, env)
	}
}

// Start opens the WAL, builds the replica and starts serving on Book[self].
func Start(opt Options) (*Host, error) {
	if opt.TickEvery == 0 {
		opt.TickEvery = 10 * time.Millisecond
	}
	if opt.SnapBytes == 0 {
		opt.SnapBytes = 1 << 20
	}
	if opt.Seed == 0 {
		opt.Seed = uint64(time.Now().UnixNano())
	}
	self := transport.AddrOf(opt.Group, opt.ID)
	listen, ok := opt.Book[self]
	if !ok {
		return nil, fmt.Errorf("host: %s is not in the address book", self)
	}
	var ids []uint64
	for a := range opt.Book {
		var g uint32
		var id uint64
		if _, err := fmt.Sscanf(string(a), "g%d/n%d", &g, &id); err != nil {
			return nil, fmt.Errorf("host: bad address %q in the book", a)
		}
		if g == opt.Group {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)

	w, err := wal.Open(filepath.Clean(opt.Dir), wal.Options{NoFsync: opt.NoFsync})
	if err != nil {
		return nil, err
	}
	h := &Host{opt: opt, self: self, wal: w, mail: make(chan func(), mailboxLen), quit: make(chan struct{}), done: make(chan struct{})}

	var tr transport.Transport = rawSender{h}
	handler := transport.Handler(h.recv)
	if opt.Admin {
		h.fnet = faulty.Wrap(tr)
		tr, handler = h.fnet, h.fnet.Filter(handler)
	}
	h.rep, err = replica.New(replica.Config{
		Kind: opt.Kind, Group: opt.Group, ID: opt.ID, Peers: ids, Storage: w, Transport: tr,
		Rand: rand.New(rand.NewPCG(opt.Seed, opt.ID)), ElectionTicks: opt.ElectionTicks,
		SnapBytes: opt.SnapBytes, Ctrl: opt.Ctrl,
	})
	if err != nil {
		w.Close()
		return nil, err
	}
	peers := map[transport.Addr]string{}
	for a, hp := range opt.Book {
		if a != self {
			peers[a] = hp
		}
	}
	h.net, err = grpcnet.NewWith(self, listen, peers, handler, func(s *grpc.Server) {
		pb.RegisterClientServer(s, h)
		if opt.Admin {
			pb.RegisterAdminServer(s, h)
		}
	})
	if err != nil {
		w.Close()
		return nil, err
	}
	h.raw.Store(h.net)
	go h.loop()
	return h, nil
}

// Addr is the host:port the replica listens on.
func (h *Host) Addr() string { return h.net.ListenAddr() }

func (h *Host) recv(from transport.Addr, env *pb.Envelope) {
	select {
	case h.mail <- func() { h.rep.Recv(from, env) }:
	default:
		h.Dropped.Add(1) // the network may lose messages; Raft retransmits
	}
}

func (h *Host) loop() {
	defer close(h.done)
	tick := time.NewTicker(h.opt.TickEvery)
	defer tick.Stop()
	for {
		select {
		case <-h.quit:
			return
		case <-tick.C:
			h.rep.Tick()
		case f := <-h.mail:
			f()
		}
	drain:
		for i := 0; i < batchLimit; i++ {
			select {
			case f := <-h.mail:
				f()
			default:
				break drain
			}
		}
		if err := h.rep.Pump(); err != nil {
			// A state machine that cannot apply a committed entry, or a failed
			// fsync: stop, never keep answering with unknown state.
			log.Fatalf("host %s: fail-stop: %v", h.self, err)
		}
	}
}

// call runs f on the replica's goroutine and waits for it.
func (h *Host) call(ctx context.Context, f func()) error {
	d := make(chan struct{})
	select {
	case h.mail <- func() { f(); close(d) }:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-d:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Do implements pb.ClientServer: the request becomes a log entry and the call
// returns when it is applied (or the replica says it is not the leader).
func (h *Host) Do(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	ch := make(chan *pb.Response, 1)
	if err := h.call(ctx, func() { h.rep.HandleClient(req, func(r *pb.Response) { ch <- r }) }); err != nil {
		return &pb.Response{Err: pb.Err_TIMEOUT, Seq: req.Seq}, nil
	}
	select {
	case r := <-ch:
		return r, nil
	case <-ctx.Done():
		return &pb.Response{Err: pb.Err_TIMEOUT, Seq: req.Seq}, nil
	}
}

// ---- admin ----------------------------------------------------------------------

func (h *Host) Block(_ context.Context, r *pb.BlockReq) (*pb.Ack, error) {
	h.fnet.Block(transport.Addr(r.Peer), r.Out, r.In)
	return &pb.Ack{}, nil
}

func (h *Host) SetDelay(_ context.Context, r *pb.DelayReq) (*pb.Ack, error) {
	h.fnet.SetDelay(transport.Addr(r.Peer), time.Duration(r.DelayMs)*time.Millisecond)
	return &pb.Ack{}, nil
}

func (h *Host) Heal(context.Context, *pb.Ack) (*pb.Ack, error) {
	h.fnet.Heal()
	return &pb.Ack{}, nil
}

func (h *Host) Status(ctx context.Context, _ *pb.StatusReq) (*pb.StatusResp, error) {
	var out *pb.StatusResp
	err := h.call(ctx, func() {
		st := h.rep.R.Status()
		cfg, mig := h.rep.Svc.Counters()
		out = &pb.StatusResp{
			Group: uint64(h.opt.Group), Id: h.opt.ID, Role: st.Role.String(), Term: st.Term, Leader: st.Lead,
			Commit: st.Commit, Applied: st.Applied, SnapIndex: st.SnapIndex, LastIndex: st.LastIndex,
			Elections: int64(st.Elections), SnapsInstalled: int64(st.SnapsInst), Compactions: int64(st.Compactions),
			ConfigNum: cfg, Migrations: mig, LogBytes: int64(h.rep.R.LogBytes()),
		}
	})
	return out, err
}

// Close stops the replica and releases the port and the WAL.
func (h *Host) Close() {
	close(h.quit)
	<-h.done
	h.net.Close()
	h.wal.Close()
}
