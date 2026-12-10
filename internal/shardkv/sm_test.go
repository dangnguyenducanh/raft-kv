package shardkv

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
)

func cfg(num uint64, owner func(shard int) uint64) *pb.Config {
	c := &pb.Config{Num: num, Shards: make([]uint64, NShards)}
	for s := range c.Shards {
		c.Shards[s] = owner(s)
	}
	return c
}

func apply(t *testing.T, m *SM, body any) *pb.Response {
	t.Helper()
	var c pb.ShardCmd
	switch b := body.(type) {
	case *pb.Request:
		c.Body = &pb.ShardCmd_Client{Client: b}
	case *pb.Config:
		c.Body = &pb.ShardCmd_Reconfig{Reconfig: b}
	case *pb.InstallShard:
		c.Body = &pb.ShardCmd_Install{Install: b}
	case *pb.DeleteShard:
		c.Body = &pb.ShardCmd_Delete{Delete: b}
	case struct{ gc *pb.DeleteShard }:
		c.Body = &pb.ShardCmd_ConfirmGc{ConfirmGc: b.gc}
	}
	b, _ := proto.Marshal(&c)
	out := m.Apply(b)
	if out == nil {
		return nil
	}
	var r pb.Response
	if err := proto.Unmarshal(out, &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

func req(client, seq uint64, op pb.OpType, key, val string) *pb.Request {
	return &pb.Request{ClientId: client, Seq: seq, Op: op, Key: key, Value: val}
}

// One shard moves from group 1 to group 2 and walks through every state of
// SPEC 5.10; the append that was executed at group 1 is not executed again at
// group 2 when the client retries it (the session travels with the shard).
func TestShardLifecycle(t *testing.T) {
	const key = "k"
	s := shardctrler.KeyShard(key)
	a, b := NewSM(1), NewSM(2)

	all1 := cfg(1, func(int) uint64 { return 1 })
	apply(t, a, all1)
	apply(t, b, all1)
	if a.State(s) != Serving || b.State(s) != Invalid {
		t.Fatalf("after config 1: a=%s b=%s", a.State(s), b.State(s))
	}
	if r := apply(t, b, req(7, 1, pb.OpType_OP_PUT, key, "x")); r.Err != pb.Err_WRONG_GROUP {
		t.Fatalf("group 2 served a shard it does not own: %v", r.Err)
	}
	apply(t, a, req(7, 1, pb.OpType_OP_PUT, key, "x"))
	apply(t, a, req(7, 2, pb.OpType_OP_APPEND, key, "y")) // executed once at group 1

	// config 2 gives this shard to group 2
	c2 := cfg(2, func(i int) uint64 {
		if i == s {
			return 2
		}
		return 1
	})
	apply(t, a, c2)
	apply(t, b, c2)
	if a.State(s) != BePulling || b.State(s) != Pulling || a.Stable() || b.Stable() {
		t.Fatalf("after config 2: a=%s b=%s", a.State(s), b.State(s))
	}
	if r := apply(t, a, req(7, 3, pb.OpType_OP_GET, key, "")); r.Err != pb.Err_WRONG_GROUP {
		t.Fatalf("frozen shard answered: %v", r.Err)
	}
	if r := apply(t, b, req(7, 3, pb.OpType_OP_GET, key, "")); r.Err != pb.Err_NOT_READY {
		t.Fatalf("pulling shard answered: %v", r.Err)
	}
	// a third configuration must wait until the migration is done
	apply(t, a, cfg(3, func(int) uint64 { return 1 }))
	if a.Config().Num != 2 {
		t.Fatal("a configuration was applied while a shard was moving")
	}

	// pull
	if _, _, ok := b.Fetch(2, s); ok {
		t.Fatal("the new owner answered a fetch for a shard it is pulling")
	}
	if _, _, ok := a.Fetch(1, s); ok {
		t.Fatal("fetch for an old configuration number was answered")
	}
	data, sessions, ok := a.Fetch(2, s)
	if !ok {
		t.Fatal("old owner refused to hand out the frozen shard")
	}
	in := &pb.InstallShard{CfgNum: 2, Shard: uint32(s), Data: data, Sessions: sessions}
	apply(t, b, &pb.InstallShard{CfgNum: 1, Shard: uint32(s), Data: data}) // stale number: ignored
	if b.State(s) != Pulling {
		t.Fatal("stale install accepted")
	}
	apply(t, b, in)
	apply(t, b, in) // duplicate: ignored
	if b.State(s) != GCing || b.Migrations != 1 {
		t.Fatalf("after install: %s, %d installs", b.State(s), b.Migrations)
	}
	// GCing already serves; the retried append (seq 2) returns the cached reply and does not run again
	if r := apply(t, b, req(7, 2, pb.OpType_OP_APPEND, key, "y")); r.Err != pb.Err_OK {
		t.Fatalf("retry at the new owner: %v", r.Err)
	}
	if r := apply(t, b, req(7, 3, pb.OpType_OP_GET, key, "")); r.Value != "xy" || !r.Found {
		t.Fatalf("value %q after the migration (want xy: the append must run once)", r.Value)
	}

	// delete at the old owner, confirm at the new one
	if r := apply(t, a, &pb.DeleteShard{CfgNum: 3, Shard: uint32(s)}); r.Err != pb.Err_NOT_READY {
		t.Fatal("delete for a configuration the group has not reached was accepted")
	}
	if r := apply(t, a, &pb.DeleteShard{CfgNum: 2, Shard: uint32(s)}); r.Err != pb.Err_OK || a.State(s) != Invalid {
		t.Fatalf("delete: %v, state %s", r.Err, a.State(s))
	}
	if r := apply(t, a, &pb.DeleteShard{CfgNum: 2, Shard: uint32(s)}); r.Err != pb.Err_OK {
		t.Fatal("a retried delete must succeed")
	}
	apply(t, b, struct{ gc *pb.DeleteShard }{&pb.DeleteShard{CfgNum: 2, Shard: uint32(s)}})
	if b.State(s) != Serving || !a.Stable() || !b.Stable() {
		t.Fatalf("end state: a=%s b=%s", a.State(s), b.State(s))
	}

	// snapshot round trip in the middle of everything
	snap := b.Snapshot()
	b2 := NewSM(2)
	if err := b2.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if string(b2.Snapshot()) != string(snap) || b2.Digest() != b.Digest() {
		t.Fatal("restore does not reproduce the state")
	}
	if err := b2.Restore(snap[:len(snap)-3]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}
