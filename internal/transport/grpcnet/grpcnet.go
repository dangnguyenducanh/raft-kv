// Package grpcnet is the production transport: one long-lived client-streaming
// gRPC call per peer, fire and forget.
//
// Sending: Send puts the envelope on a bounded per-peer queue and returns; if
// the queue is full the envelope is dropped (Raft retransmits). One goroutine
// per peer drains the queue into the stream and reconnects with exponential
// backoff when the stream breaks. Receiving: every incoming stream is read by
// its own goroutine that hands envelopes to the Handler.
package grpcnet

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

const (
	queueLen = 4096
	// MaxMsg bounds one envelope; a snapshot travels in a single message.
	MaxMsg = 64 << 20
)

type Net struct {
	pb.UnimplementedRaftServer
	self    transport.Addr
	handler transport.Handler
	srv     *grpc.Server
	lis     net.Listener

	mu    sync.Mutex
	peers map[transport.Addr]*peer

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	Dropped atomic.Int64 // envelopes dropped because a queue was full
}

type peer struct {
	addr  string // host:port
	queue chan *pb.Envelope
}

// New listens on listen ("127.0.0.1:0" picks a port) and starts serving.
// peers maps every other replica to its host:port; more can be added later
// with AddPeer.
func New(self transport.Addr, listen string, peers map[transport.Addr]string, h transport.Handler) (*Net, error) {
	return NewWith(self, listen, peers, h, nil)
}

// NewWith is New plus a hook that registers more services on the same gRPC
// server before it starts serving (the production host adds the client and
// admin services this way, so one replica needs one port).
func NewWith(self transport.Addr, listen string, peers map[transport.Addr]string, h transport.Handler, register func(*grpc.Server)) (*Net, error) {
	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Net{
		self: self, handler: h, lis: lis, peers: map[transport.Addr]*peer{},
		ctx: ctx, cancel: cancel,
		srv: grpc.NewServer(grpc.MaxRecvMsgSize(MaxMsg), grpc.MaxSendMsgSize(MaxMsg)),
	}
	pb.RegisterRaftServer(n.srv, n)
	if register != nil {
		register(n.srv)
	}
	n.wg.Add(1)
	go func() { defer n.wg.Done(); _ = n.srv.Serve(lis) }()
	for a, hp := range peers {
		n.AddPeer(a, hp)
	}
	return n, nil
}

// ListenAddr is the actual host:port (useful with port 0).
func (n *Net) ListenAddr() string { return n.lis.Addr().String() }

func (n *Net) AddPeer(a transport.Addr, hostport string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.peers[a]; ok {
		return
	}
	p := &peer{addr: hostport, queue: make(chan *pb.Envelope, queueLen)}
	n.peers[a] = p
	n.wg.Add(1)
	go n.sendLoop(p)
}

// Send implements transport.Transport.
func (n *Net) Send(to transport.Addr, env *pb.Envelope) {
	n.mu.Lock()
	p := n.peers[to]
	n.mu.Unlock()
	if p == nil {
		return
	}
	select {
	case p.queue <- env:
	default:
		n.Dropped.Add(1)
	}
}

func (n *Net) sendLoop(p *peer) {
	defer n.wg.Done()
	backoff := 20 * time.Millisecond
	for n.ctx.Err() == nil {
		start := time.Now()
		n.stream(p)
		if time.Since(start) > time.Second {
			backoff = 20 * time.Millisecond // it was a healthy connection that broke
		}
		select {
		case <-n.ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
}

// stream connects and pumps the queue until the connection breaks.
func (n *Net) stream(p *peer) {
	conn, err := grpc.NewClient(p.addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMsg), grpc.MaxCallRecvMsgSize(MaxMsg)))
	if err != nil {
		return
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	st, err := pb.NewRaftClient(conn).Stream(ctx)
	if err != nil {
		return
	}
	// Whatever piled up while the peer was unreachable is stale by now; Raft
	// retransmits what still matters, so start from an empty queue.
	for drained := false; !drained; {
		select {
		case <-p.queue:
		default:
			drained = true
		}
	}
	for {
		select {
		case <-n.ctx.Done():
			return
		case env := <-p.queue:
			if err := st.Send(env); err != nil {
				return // connection broke: the caller reconnects with backoff
			}
		}
	}
}

// Stream implements the server side: read envelopes until the client goes away.
func (n *Net) Stream(s grpc.ClientStreamingServer[pb.Envelope, pb.Ack]) error {
	for {
		env, err := s.Recv()
		if err != nil {
			if err == io.EOF {
				return s.SendAndClose(&pb.Ack{})
			}
			return err
		}
		n.handler(transport.AddrOf(env.Group, env.From), env)
	}
}

// Close stops the server and all senders.
func (n *Net) Close() {
	n.cancel()
	n.srv.Stop()
	n.wg.Wait()
}
