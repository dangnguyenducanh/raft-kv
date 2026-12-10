// Package shardkv is the state machine and server of one replica group of the
// sharded store (SPEC 5.10). Keys map to one of 16 shards; the shard
// controller assigns shards to groups; when the assignment changes, the new
// owner pulls the shard (data and client sessions) from the old owner.
//
// Per shard a group keeps a state:
//
//	Invalid    not owned, no data
//	Serving    owned and complete: client requests are executed
//	Pulling    owned in the current config but the data is still at the old
//	           owner: requests get NOT_READY
//	BePulling  no longer owned; the data is kept, frozen, until the new owner
//	           has it and says so (requests get WRONG_GROUP)
//	GCing      owned, data installed, the old owner still has to be told to
//	           delete its copy; already serves requests
//
// Everything that changes this state is a log entry (pb.ShardCmd) applied
// deterministically by every replica of the group. The background traffic
// between groups (polling the controller, FetchShard, DeleteShard) only
// *triggers* such entries and is idempotent, guarded by the config number and
// the shard state. At most one configuration change is in flight at a time:
// the next configuration is only applied when every shard is Serving or
// Invalid, so a chain of moves can never skip a step.
package shardkv

import (
	"hash/fnv"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/enc"
	"github.com/dangnguyenducanh/raft-kv/internal/kv"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/shardctrler"
)

const NShards = shardctrler.NShards

type ShardState uint8

const (
	Invalid ShardState = iota
	Serving
	Pulling
	BePulling
	GCing
)

func (s ShardState) String() string {
	return [...]string{"invalid", "serving", "pulling", "bepulling", "gcing"}[s]
}

type shard struct {
	state ShardState
	store *kv.Store // the shard's keys and its client sessions
}

func fresh(st ShardState) *shard { return &shard{state: st, store: kv.New()} }

// SM is the replicated state machine of one group.
type SM struct {
	gid    uint64
	cur    *pb.Config
	prev   *pb.Config // the configuration before cur (where Pulling shards come from)
	shards [NShards]*shard

	// Hooks for the simulator's checkers; nil in production.
	OnExec    func(cfgNum uint64, shard int, gid uint64) // a client request was executed for a shard
	OnInstall func(cfgNum uint64, shard int, gid uint64) // a pulled shard was installed

	// Migrations counts shards installed since this process started (status
	// endpoint only; replayed entries count again after a restart).
	Migrations int
}

func NewSM(gid uint64) *SM {
	m := &SM{gid: gid, cur: shardctrler.NewConfig0(), prev: shardctrler.NewConfig0()}
	for i := range m.shards {
		m.shards[i] = fresh(Invalid)
	}
	return m
}

func marshal(m proto.Message) []byte {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

// Cmd wraps a client request as a log entry.
func ClientCmd(req *pb.Request) []byte {
	return marshal(&pb.ShardCmd{Body: &pb.ShardCmd_Client{Client: req}})
}

func (m *SM) Config() *pb.Config     { return m.cur }
func (m *SM) Prev() *pb.Config       { return m.prev }
func (m *SM) State(s int) ShardState { return m.shards[s].state }

// Stable: every shard is Serving or Invalid, i.e. no migration is in progress,
// so the next configuration may be applied.
func (m *SM) Stable() bool {
	for _, sh := range m.shards {
		if sh.state != Serving && sh.state != Invalid {
			return false
		}
	}
	return true
}

// Apply executes one committed log entry and returns its marshalled
// pb.Response (client requests, DeleteShard) or nil.
func (m *SM) Apply(cmd []byte) []byte {
	var c pb.ShardCmd
	if err := proto.Unmarshal(cmd, &c); err != nil {
		return nil // not a shard command: every replica ignores it the same way
	}
	switch b := c.Body.(type) {
	case *pb.ShardCmd_Client:
		return m.client(b.Client)
	case *pb.ShardCmd_Reconfig:
		m.reconfig(b.Reconfig)
	case *pb.ShardCmd_Install:
		m.install(b.Install)
	case *pb.ShardCmd_Delete:
		return m.delete(b.Delete)
	case *pb.ShardCmd_ConfirmGc:
		m.confirmGC(b.ConfirmGc)
	}
	return nil
}

// client: SPEC 5.10 rule 5. The reply of a request that was not executed
// (WRONG_GROUP, NOT_READY) is not recorded in any session, so the client can
// retry the same (client_id, seq) here later or at the group that owns the
// shard now.
func (m *SM) client(req *pb.Request) []byte {
	s := shardctrler.KeyShard(req.Key)
	sh := m.shards[s]
	state := sh.state
	if raft.Mutant == "M11" && state == BePulling {
		state = Serving // mutant M11: a shard that moved away keeps accepting writes nobody will ever pull
	}
	switch state {
	case Serving, GCing:
		if m.OnExec != nil {
			m.OnExec(m.cur.Num, s, m.gid)
		}
		return sh.store.Apply(marshal(req))
	case Pulling:
		return marshal(&pb.Response{Err: pb.Err_NOT_READY})
	}
	return marshal(&pb.Response{Err: pb.Err_WRONG_GROUP})
}

// reconfig: SPEC 5.10 rule 2. Applied only for the next number and only when
// no migration is running; otherwise it is ignored (the leader asks again).
func (m *SM) reconfig(cfg *pb.Config) {
	if cfg.Num != m.cur.Num+1 || len(cfg.Shards) != NShards || !m.Stable() {
		return
	}
	for s := 0; s < NShards; s++ {
		oldG, newG := m.cur.Shards[s], cfg.Shards[s]
		switch {
		case oldG == m.gid && newG != m.gid:
			if newG == 0 {
				// Unassigned: nobody pulls it, so the data is dropped (a
				// limit: the sharded tests never leave a shard without a group).
				m.shards[s] = fresh(Invalid)
			} else {
				m.shards[s].state = BePulling
			}
		case oldG != m.gid && newG == m.gid:
			if oldG == 0 {
				m.shards[s] = fresh(Serving) // nobody had it: starts empty
			} else {
				m.shards[s] = fresh(Pulling)
			}
		}
	}
	m.prev, m.cur = m.cur, cfg
}

// install: rule 3. Only for the current number and a shard that is waiting.
func (m *SM) install(in *pb.InstallShard) {
	s := int(in.Shard)
	if s < 0 || s >= NShards || in.CfgNum != m.cur.Num || m.shards[s].state != Pulling {
		return
	}
	sessions := in.Sessions
	if raft.Mutant == "M10" {
		sessions = nil // mutant M10: the client sessions do not travel with the shard
	}
	data := in.Data
	if raft.Mutant == "M12" {
		data = nil // mutant M12: the shard arrives empty (the data is lost in the migration)
	}
	st, err := kv.FromParts(data, sessions)
	if err != nil {
		panic("shardkv: corrupt shard data in a committed entry: " + err.Error())
	}
	m.shards[s] = &shard{state: GCing, store: st}
	m.Migrations++
	if m.OnInstall != nil {
		m.OnInstall(m.cur.Num, s, m.gid)
	}
}

// delete: rule 4, at the OLD owner. The result tells the caller (through the
// pending request's reply) whether the shard is gone here.
func (m *SM) delete(d *pb.DeleteShard) []byte {
	s := int(d.Shard)
	if s < 0 || s >= NShards {
		return marshal(&pb.Response{Err: pb.Err_NOT_READY})
	}
	switch {
	case d.CfgNum < m.cur.Num:
		return marshal(&pb.Response{}) // long done: this group moved on
	case d.CfgNum > m.cur.Num:
		return marshal(&pb.Response{Err: pb.Err_NOT_READY}) // has not applied that config yet
	}
	switch m.shards[s].state {
	case BePulling:
		m.shards[s] = fresh(Invalid)
		return marshal(&pb.Response{})
	case Invalid:
		return marshal(&pb.Response{}) // a retried delete
	}
	return marshal(&pb.Response{Err: pb.Err_NOT_READY})
}

// confirmGC: rule 4 at the NEW owner: the old owner deleted its copy.
func (m *SM) confirmGC(d *pb.DeleteShard) {
	s := int(d.Shard)
	if s >= 0 && s < NShards && d.CfgNum == m.cur.Num && m.shards[s].state == GCing {
		m.shards[s].state = Serving
	}
}

// Fetch is the read side of a migration (SPEC 5.10 rule 3): the data of a
// BePulling shard. The data is frozen from the moment the group applied the
// configuration (BePulling shards accept no requests), so any replica that has
// applied that configuration returns exactly the same bytes; there is no need
// to ask the leader.
func (m *SM) Fetch(cfgNum uint64, s int) (data, sessions []byte, ok bool) {
	if s < 0 || s >= NShards || cfgNum != m.cur.Num || m.shards[s].state != BePulling {
		return nil, nil, false
	}
	data, sessions = m.shards[s].store.Parts()
	return data, sessions, true
}

// Digest hashes the whole state (convergence checks).
func (m *SM) Digest() uint64 {
	h := fnv.New64a()
	h.Write(m.Snapshot())
	return h.Sum64()
}

// Snapshot: bytes(cur), bytes(prev), then per shard: state byte, bytes(data),
// bytes(sessions).
func (m *SM) Snapshot() []byte {
	var b []byte
	b = enc.AppendBytes(b, marshal(m.cur))
	b = enc.AppendBytes(b, marshal(m.prev))
	for _, sh := range m.shards {
		d, ss := sh.store.Parts()
		b = enc.AppendUvarint(b, uint64(sh.state))
		b = enc.AppendBytes(b, d)
		b = enc.AppendBytes(b, ss)
	}
	return b
}

func (m *SM) Restore(data []byte) error {
	r := enc.NewReader(data)
	cur, prev := &pb.Config{}, &pb.Config{}
	if err := proto.Unmarshal(r.Bytes(), cur); err != nil {
		return enc.ErrCorrupt
	}
	if err := proto.Unmarshal(r.Bytes(), prev); err != nil {
		return enc.ErrCorrupt
	}
	var shards [NShards]*shard
	for i := range shards {
		st := ShardState(r.Uvarint())
		d, ss := r.Bytes(), r.Bytes()
		if r.Err != nil || st > GCing {
			return enc.ErrCorrupt
		}
		store, err := kv.FromParts(d, ss)
		if err != nil {
			return err
		}
		shards[i] = &shard{state: st, store: store}
	}
	if err := r.Done(); err != nil || len(cur.Shards) != NShards || len(prev.Shards) != NShards {
		return enc.ErrCorrupt
	}
	m.cur, m.prev, m.shards = cur, prev, shards
	return nil
}
