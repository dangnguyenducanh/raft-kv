package host

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/replica"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type spec struct {
	group uint32
	kind  replica.Kind
	n     int
}

type cluster struct {
	t     *testing.T
	book  map[transport.Addr]string
	ctrl  []transport.Addr
	dirs  map[transport.Addr]string
	hosts map[transport.Addr]*Host
	specs []spec
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func newCluster(t *testing.T, specs ...spec) *cluster {
	c := &cluster{t: t, book: map[transport.Addr]string{}, dirs: map[transport.Addr]string{}, hosts: map[transport.Addr]*Host{}, specs: specs}
	for _, s := range specs {
		for id := uint64(1); id <= uint64(s.n); id++ {
			a := transport.AddrOf(s.group, id)
			c.book[a] = freePort(t)
			c.dirs[a] = t.TempDir()
			if s.kind == replica.Ctrl {
				c.ctrl = append(c.ctrl, a)
			}
		}
	}
	for _, s := range specs {
		for id := uint64(1); id <= uint64(s.n); id++ {
			c.start(s, id)
		}
	}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			if h != nil {
				h.Close()
			}
		}
	})
	return c
}

func (c *cluster) start(s spec, id uint64) {
	a := transport.AddrOf(s.group, id)
	h, err := Start(Options{Kind: s.kind, Group: s.group, ID: id, Book: c.book, Ctrl: c.ctrl, Dir: c.dirs[a], Admin: true, SnapBytes: 4096})
	if err != nil {
		c.t.Fatal(err)
	}
	c.hosts[a] = h
}

func (c *cluster) stop(a transport.Addr) {
	c.hosts[a].Close()
	c.hosts[a] = nil
}

func (c *cluster) restart(a transport.Addr) {
	var g uint32
	var id uint64
	fmt.Sscanf(string(a), "g%d/n%d", &g, &id)
	for _, s := range c.specs {
		if s.group == g {
			c.start(s, id)
		}
	}
}

func (c *cluster) status(a transport.Addr) *pb.StatusResp {
	cc, err := grpc.NewClient(c.book[a], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := pb.NewAdminClient(cc).Status(ctx, &pb.StatusReq{})
	if err != nil {
		return nil
	}
	return st
}

// leader waits for a leader of group g.
func (c *cluster) leader(g uint32) transport.Addr {
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for a, h := range c.hosts {
			var ag uint32
			fmt.Sscanf(string(a), "g%d/", &ag)
			if h == nil || ag != g {
				continue
			}
			if st := c.status(a); st != nil && st.Role == "leader" {
				return a
			}
		}
	}
	c.t.Fatalf("no leader in group %d", g)
	return ""
}

func ctx(t *testing.T, d time.Duration) context.Context {
	c, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return c
}

func put(t *testing.T, ck interface {
	Do(context.Context, *pb.Request) (*pb.Response, int, error)
}, k, v string) {
	t.Helper()
	if _, _, err := ck.Do(ctx(t, 30*time.Second), &pb.Request{Op: pb.OpType_OP_PUT, Key: k, Value: v}); err != nil {
		t.Fatalf("put %s: %v", k, err)
	}
}

func get(t *testing.T, ck interface {
	Do(context.Context, *pb.Request) (*pb.Response, int, error)
}, k string) (string, bool) {
	t.Helper()
	r, _, err := ck.Do(ctx(t, 30*time.Second), &pb.Request{Op: pb.OpType_OP_GET, Key: k})
	if err != nil {
		t.Fatalf("get %s: %v", k, err)
	}
	return r.Value, r.Found
}

// A real 3-replica group over gRPC and the real WAL: values survive the loss
// of the leader process and a restart from disk.
func TestGroupSurvivesLeaderRestart(t *testing.T) {
	c := newCluster(t, spec{1, replica.KV, 3})
	_, hp := GroupServers(c.book, 1)
	pool := NewPool()
	defer pool.Close()
	ck := NewClerk(pool, hp)
	for i := 0; i < 50; i++ {
		put(t, ck, fmt.Sprint("k", i), fmt.Sprint("v", i))
	}
	l := c.leader(1)
	c.stop(l)
	for i := 50; i < 80; i++ { // writes continue under the new leader
		put(t, ck, fmt.Sprint("k", i), fmt.Sprint("v", i))
	}
	c.restart(l)
	for i := 0; i < 80; i++ {
		if v, ok := get(t, ck, fmt.Sprint("k", i)); !ok || v != fmt.Sprint("v", i) {
			t.Fatalf("k%d = %q, %v", i, v, ok)
		}
	}
	// the restarted replica catches up (log or snapshot) and agrees with the others
	deadline := time.Now().Add(10 * time.Second)
	for {
		a, b := c.status(l), c.status(c.leader(1))
		if a != nil && b != nil && a.Applied == b.Applied {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted replica did not catch up: %v vs %v", a, b)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The sharded store over real gRPC: controller group plus two replica groups;
// group 2 joins while data is in group 1 and the shards move across processes.
func TestShardedMigrationOverGRPC(t *testing.T) {
	c := newCluster(t, spec{100, replica.Ctrl, 3}, spec{1, replica.ShardKV, 3}, spec{2, replica.ShardKV, 3})
	pool := NewPool()
	defer pool.Close()
	ctrlNames, ctrlHP := GroupServers(c.book, 100)
	adm := NewClerk(pool, ctrlHP)
	join := func(g uint32) {
		names, _ := GroupServers(c.book, g)
		_, _, err := adm.Do(ctx(t, 30*time.Second), &pb.Request{Op: pb.OpType_OP_JOIN, Join: []*pb.GroupServers{{Gid: uint64(g), Servers: names}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	join(1)
	ck := NewShardClerk(pool, c.book, ctrlNames)
	for i := 0; i < 40; i++ {
		put(t, ck, fmt.Sprint("key", i), fmt.Sprint("val", i))
	}
	join(2)
	for i := 40; i < 60; i++ { // writes during the migration
		put(t, ck, fmt.Sprint("key", i), fmt.Sprint("val", i))
	}
	for i := 0; i < 60; i++ {
		if v, ok := get(t, ck, fmt.Sprint("key", i)); !ok || v != fmt.Sprint("val", i) {
			t.Fatalf("key%d = %q, %v after the migration", i, v, ok)
		}
	}
	moved := int64(0)
	for _, a := range []transport.Addr{"g2/n1", "g2/n2", "g2/n3"} {
		if st := c.status(a); st != nil {
			moved = max(moved, st.Migrations)
		}
	}
	if moved == 0 {
		t.Fatal("group 2 never installed a shard")
	}
	t.Logf("group 2 installed %d shards from group 1", moved)
}
