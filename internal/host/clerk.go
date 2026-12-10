package host

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/client"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

// Pool is a set of lazily dialled client connections to replicas.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewPool() *Pool { return &Pool{conns: map[string]*grpc.ClientConn{}} }

func (p *Pool) client(hostport string) (pb.ClientClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, ok := p.conns[hostport]
	if !ok {
		var err error
		c, err = grpc.NewClient(hostport, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		p.conns[hostport] = c
	}
	return pb.NewClientClient(c), nil
}

// Do sends one request and returns the answer, or nil if the replica is
// unreachable within timeout (the event-driven clerk then tries another).
func (p *Pool) Do(hostport string, req *pb.Request, timeout time.Duration) *pb.Response {
	cl, err := p.client(hostport)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := cl.Do(ctx, req)
	if err != nil {
		return nil
	}
	return resp
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
}

// rpcTimeout bounds one attempt of the blocking clerks; the event-driven
// clerks' own timeout (1 s) decides when to try another replica.
const rpcTimeout = 3 * time.Second

type result struct {
	resp     *pb.Response
	attempts int
}

// Clerk is the blocking client of one Raft group (plain KV or controller): a
// mutex-guarded client.Clerk whose Env sends over gRPC and whose timers are
// real. Servers are host:port in replica-id order (server i is replica i+1).
type Clerk struct {
	mu   sync.Mutex
	pool *Pool
	ck   *client.Clerk
	srv  []string
}

type clerkEnv struct{ c *Clerk }

func (e clerkEnv) Send(server int, req *pb.Request) {
	c := e.c
	go func() {
		if resp := c.pool.Do(c.srv[server], req, rpcTimeout); resp != nil {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.ck.OnResponse(req.Seq, resp)
		}
	}()
}

func (e clerkEnv) After(d int64, f func()) {
	time.AfterFunc(time.Duration(d), func() {
		e.c.mu.Lock()
		defer e.c.mu.Unlock()
		f()
	})
}

// NewClerk makes a clerk with a fresh random client id.
func NewClerk(pool *Pool, servers []string) *Clerk {
	c := &Clerk{pool: pool, srv: servers}
	rnd := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	c.ck = client.New(rnd.Uint64()|1, len(servers), clerkEnv{c}, rnd)
	return c
}

var ErrDeadline = errors.New("host: request did not complete before the deadline")

// Do runs one request to completion. The clerk allows one outstanding request:
// after ErrDeadline it must not be used again.
func (c *Clerk) Do(ctx context.Context, req *pb.Request) (*pb.Response, int, error) {
	ch := make(chan result, 1)
	c.mu.Lock()
	c.ck.Do(req, func(resp *pb.Response, attempts int) { ch <- result{resp, attempts} })
	c.mu.Unlock()
	select {
	case r := <-ch:
		return r.resp, r.attempts, nil
	case <-ctx.Done():
		return nil, 0, ErrDeadline
	}
}

// ShardClerk is the blocking client of the sharded store. Book maps replica
// names ("g1/n1") to host:port.
type ShardClerk struct {
	mu   sync.Mutex
	pool *Pool
	ck   *client.ShardClerk
	book map[transport.Addr]string
}

type shardEnv struct{ c *ShardClerk }

func (e shardEnv) Send(to string, req *pb.Request) {
	c := e.c
	hp, ok := c.book[transport.Addr(to)]
	if !ok {
		return
	}
	go func() {
		if resp := c.pool.Do(hp, req, rpcTimeout); resp != nil {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.ck.OnResponse(req.Seq, resp)
		}
	}()
}

func (e shardEnv) After(d int64, f func()) {
	time.AfterFunc(time.Duration(d), func() {
		e.c.mu.Lock()
		defer e.c.mu.Unlock()
		f()
	})
}

func NewShardClerk(pool *Pool, book map[transport.Addr]string, ctrl []string) *ShardClerk {
	c := &ShardClerk{pool: pool, book: book}
	rnd := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	c.ck = client.NewShardClerk(rnd.Uint64()|1, ctrl, shardEnv{c}, rnd)
	return c
}

func (c *ShardClerk) Do(ctx context.Context, req *pb.Request) (*pb.Response, int, error) {
	ch := make(chan result, 1)
	c.mu.Lock()
	c.ck.Do(req, func(resp *pb.Response, attempts int) { ch <- result{resp, attempts} })
	c.mu.Unlock()
	select {
	case r := <-ch:
		return r.resp, r.attempts, nil
	case <-ctx.Done():
		return nil, 0, ErrDeadline
	}
}
