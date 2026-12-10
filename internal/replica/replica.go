// Package replica glues one replica of one Raft group together: the Raft core,
// the rsm host, one of the three services (plain KV, shard controller, sharded
// KV) and the transport. The simulator (several groups on a virtual clock) and
// the production host (one replica per OS process) both drive this very type,
// so the multi-group tests exercise the code that runs in production.
//
// Like everything below it, Replica has no goroutines and no clock. The driver
// calls, in this order, after every batch of inputs:
//
//	for { rd, ok := Ready(); if !ok { break }; Release(rd) }; Check()
//
// where Ready makes the buffered writes durable (one fsync) and Release sends
// the messages, applies the committed entries and compacts. The simulator
// splits the two calls by the virtual duration of the fsync.
package replica

import (
	"fmt"
	"math/rand/v2"

	"github.com/dangnguyenducanh/raft-kv/internal/kv"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/rsm"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
	"github.com/dangnguyenducanh/raft-kv/internal/shardkv"
	"github.com/dangnguyenducanh/raft-kv/internal/storage"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type Kind string

const (
	KV      Kind = "kv"      // one group, plain replicated KV
	Ctrl    Kind = "ctrl"    // the shard controller group
	ShardKV Kind = "shardkv" // a replica group of the sharded store
)

// Service is what a replica offers on top of Raft.
type Service interface {
	// HandleClient serves a client request; reply is called once, or never if
	// this replica crashes first.
	HandleClient(req *pb.Request, reply func(*pb.Response))
	// Recv gets the envelopes that are not Raft messages and not client requests.
	Recv(from transport.Addr, env *pb.Envelope)
	// Tick is called once per Raft tick (leader-side background work).
	Tick()
	// Counters: current config number and shards installed (sharded groups).
	Counters() (configNum uint64, migrations int64)
}

type Config struct {
	Kind             Kind
	Group            uint32
	ID               uint64
	Peers            []uint64 // replica ids of this group, sorted, includes ID
	Storage          storage.Storage
	Transport        transport.Transport
	Rand             *rand.Rand
	ElectionTicks    [2]int // default [30, 60) ticks
	HeartbeatTicks   int    // default 5
	MaxEntriesPerMsg int
	SnapBytes        int              // snapshot threshold in log bytes (0 = never)
	Ctrl             []transport.Addr // ShardKV: replicas of the controller group
	// OnShardSM, if set, is called with the new sharded state machine before it
	// applies anything (the simulator installs its checker hooks here).
	OnShardSM func(*shardkv.SM)
}

type Replica struct {
	Kind  Kind
	Group uint32
	ID    uint64

	R   *raft.Raft
	RS  *rsm.Server
	Svc Service

	// exactly one of these is set, according to Kind
	KVStore *kv.Store
	CtrlSM  *shardctrler.Store
	ShardSM *shardkv.SM

	tr transport.Transport
}

func New(cfg Config) (*Replica, error) {
	if cfg.ElectionTicks == [2]int{} {
		cfg.ElectionTicks = [2]int{30, 60}
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = 5
	}
	r, err := raft.New(raft.Config{
		ID: cfg.ID, Peers: cfg.Peers, ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		MaxEntriesPerMsg: cfg.MaxEntriesPerMsg, Rand: cfg.Rand, Storage: cfg.Storage,
	})
	if err != nil {
		return nil, err
	}
	p := &Replica{Kind: cfg.Kind, Group: cfg.Group, ID: cfg.ID, R: r, tr: cfg.Transport}
	var sm rsm.StateMachine
	switch cfg.Kind {
	case KV:
		p.KVStore = kv.New()
		sm = p.KVStore
	case Ctrl:
		p.CtrlSM = shardctrler.New()
		sm = p.CtrlSM
	case ShardKV:
		p.ShardSM = shardkv.NewSM(uint64(cfg.Group))
		if cfg.OnShardSM != nil {
			cfg.OnShardSM(p.ShardSM)
		}
		sm = p.ShardSM
	default:
		return nil, fmt.Errorf("replica: unknown kind %q", cfg.Kind)
	}
	p.RS = rsm.New(r, sm, cfg.SnapBytes)
	switch cfg.Kind {
	case KV:
		p.Svc = kv.NewServer(r, p.RS, p.KVStore)
	case Ctrl:
		p.Svc = shardctrler.NewServer(r, p.RS, p.CtrlSM)
	case ShardKV:
		p.Svc = shardkv.NewServer(r, p.RS, p.ShardSM, cfg.Transport, cfg.Group, cfg.ID, cfg.Ctrl)
	}
	return p, nil
}

// Tick advances logical time by one tick.
func (p *Replica) Tick() {
	p.R.Tick()
	p.Svc.Tick()
}

// Recv handles one envelope that arrived from the network. A client request
// that arrives this way (a replica of another group asking the controller) is
// answered with an envelope to the sender.
func (p *Replica) Recv(from transport.Addr, env *pb.Envelope) {
	switch b := env.Body.(type) {
	case *pb.Envelope_Raft:
		p.R.Step(b.Raft)
	case *pb.Envelope_Client:
		p.Svc.HandleClient(b.Client, func(resp *pb.Response) {
			p.send(from, &pb.Envelope{Body: &pb.Envelope_ClientResp{ClientResp: resp}})
		})
	default:
		p.Svc.Recv(from, env)
	}
}

// HandleClient serves a request from a client.
func (p *Replica) HandleClient(req *pb.Request, reply func(*pb.Response)) {
	p.Svc.HandleClient(req, reply)
}

func (p *Replica) send(to transport.Addr, env *pb.Envelope) {
	env.Group, env.From = p.Group, p.ID
	p.tr.Send(to, env)
}

// Ready makes buffered writes durable and returns the next batch of work.
func (p *Replica) Ready() (raft.Ready, bool) { return p.R.Ready() }

// Release sends the batch's messages, restores a received snapshot, applies the
// committed entries, tells Raft, and compacts the log if it grew too large.
func (p *Replica) Release(rd raft.Ready) error {
	for _, m := range rd.Messages {
		p.send(transport.AddrOf(p.Group, m.To), &pb.Envelope{To: m.To, Body: &pb.Envelope_Raft{Raft: m}})
	}
	if rd.Snapshot != nil {
		if err := p.RS.Restore(rd.Snapshot.Data); err != nil {
			return fmt.Errorf("restore snapshot at %d: %w", rd.Snapshot.Index, err)
		}
	}
	for _, e := range rd.Committed {
		p.RS.ApplyEntry(e)
	}
	p.R.Advance(rd)
	return p.RS.MaybeCompact()
}

// Check answers the requests of a deposed leader with NOT_LEADER.
func (p *Replica) Check() { p.RS.Check() }

// Pump runs Ready/Release until nothing is left (the production loop; the
// fsync happens inside Ready).
func (p *Replica) Pump() error {
	for {
		rd, ok := p.Ready()
		if !ok {
			break
		}
		if err := p.Release(rd); err != nil {
			return err
		}
	}
	p.Check()
	return nil
}

// Digest hashes the state machine (convergence checks).
func (p *Replica) Digest() uint64 {
	switch p.Kind {
	case KV:
		return p.KVStore.Digest()
	case Ctrl:
		return p.CtrlSM.Digest()
	}
	return p.ShardSM.Digest()
}
