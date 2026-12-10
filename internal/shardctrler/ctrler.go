// Package shardctrler is the configuration service of the sharded store
// (SPEC 5.9): a replicated state machine that holds the history of shard
// assignments. Join, Leave and Move create the next configuration; Query reads
// one. It runs on its own Raft group.
//
// Like the other state machines it is deterministic: no clock, no randomness,
// no map iteration where the order could matter (groups and shards are kept in
// sorted slices and arrays).
package shardctrler

import (
	"hash/fnv"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/enc"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// NShards is fixed (SPEC D11).
const NShards = 16

// KeyShard is the shard of a key: fnv32a(key) mod 16.
func KeyShard(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % NShards)
}

// Rebalance computes the owners of the 16 shards for the groups gids (sorted,
// unique), starting from the current owners old (0 = unassigned or a group
// that is gone).
//
// It is
//   - balanced: every group ends with floor(16/G) or ceil(16/G) shards;
//   - minimal: only shards of removed groups, and the excess of groups above
//     their target, move. The groups that hold the most shards today get the
//     "+1" targets (the 16 mod G larger ones), so no shard moves that need not;
//   - deterministic: ties are broken by gid and shard number, never by map order.
//
// With no groups every shard goes to 0.
func Rebalance(old []uint64, gids []uint64) []uint64 {
	out := slices.Clone(old)
	if len(gids) == 0 {
		return make([]uint64, NShards)
	}
	owned := make(map[uint64][]int, len(gids)) // per live group: its shards, ascending
	for _, g := range gids {
		owned[g] = nil
	}
	var free []int
	for s, g := range old {
		if _, ok := owned[g]; ok {
			owned[g] = append(owned[g], s)
		} else {
			free = append(free, s)
		}
	}
	// who gets the extra shard: the groups with the most shards today (ties: lower gid)
	order := slices.Clone(gids)
	slices.SortFunc(order, func(a, b uint64) int {
		if d := len(owned[b]) - len(owned[a]); d != 0 {
			return d
		}
		return int(int64(a) - int64(b))
	})
	q, r := NShards/len(gids), NShards%len(gids)
	target := make(map[uint64]int, len(gids))
	for i, g := range order {
		target[g] = q
		if i < r {
			target[g] = q + 1
		}
	}
	// release the highest-numbered shards of groups above target
	for _, g := range gids {
		for len(owned[g]) > target[g] {
			n := len(owned[g])
			free = append(free, owned[g][n-1])
			owned[g] = owned[g][:n-1]
		}
	}
	slices.Sort(free)
	// hand every free shard to the group furthest below its target (ties: lower gid)
	for _, s := range free {
		best := gids[0]
		for _, g := range gids {
			if target[g]-len(owned[g]) > target[best]-len(owned[best]) {
				best = g
			}
		}
		owned[best] = append(owned[best], s)
		out[s] = best
	}
	return out
}

// GroupIDs lists the gids of a configuration, ascending.
func GroupIDs(c *pb.Config) []uint64 {
	ids := make([]uint64, len(c.Groups))
	for i, g := range c.Groups {
		ids[i] = g.Gid
	}
	return ids
}

// ServersOf returns the servers of group gid in config c (nil if it has none).
func ServersOf(c *pb.Config, gid uint64) []string {
	for _, g := range c.Groups {
		if g.Gid == gid {
			return g.Servers
		}
	}
	return nil
}

// NewConfig0 is the configuration before anything joined.
func NewConfig0() *pb.Config { return &pb.Config{Shards: make([]uint64, NShards)} }

type session struct {
	seq   uint64
	reply []byte
}

// Store is the controller state machine.
type Store struct {
	configs  []*pb.Config // configs[i].Num == i
	sessions map[uint64]*session
}

func New() *Store {
	return &Store{configs: []*pb.Config{NewConfig0()}, sessions: map[uint64]*session{}}
}

func marshal(m proto.Message) []byte {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

// Latest is the newest configuration (read-only).
func (s *Store) Latest() *pb.Config { return s.configs[len(s.configs)-1] }

// Config returns configuration num, or the latest one if num is out of range.
func (s *Store) Config(num int64) *pb.Config {
	if num < 0 || num >= int64(len(s.configs)) {
		return s.Latest()
	}
	return s.configs[num]
}

// Apply executes one committed command (a marshalled pb.Request).
//
// Join, Leave and Move go through the same (client_id, seq) deduplication as the
// key-value service (a retried Join must not create two configurations).
// Query changes nothing, so it skips the session table: a replica that
// restarts with a new client id, or a client that retries, simply asks again.
func (s *Store) Apply(cmd []byte) []byte {
	var req pb.Request
	if err := proto.Unmarshal(cmd, &req); err != nil {
		return nil
	}
	if req.Op == pb.OpType_OP_QUERY {
		return marshal(&pb.Response{Config: s.Config(req.Num)})
	}
	if ss, ok := s.sessions[req.ClientId]; ok {
		if req.Seq < ss.seq {
			return marshal(&pb.Response{Err: pb.Err_STALE})
		}
		if req.Seq == ss.seq {
			return ss.reply
		}
	}
	switch req.Op {
	case pb.OpType_OP_JOIN:
		s.join(req.Join)
	case pb.OpType_OP_LEAVE:
		s.leave(req.Leave)
	case pb.OpType_OP_MOVE:
		s.move(int(req.Shard), req.Gid)
	}
	reply := marshal(&pb.Response{})
	s.sessions[req.ClientId] = &session{seq: req.Seq, reply: reply}
	return reply
}

// next starts a copy of the latest configuration with Num+1.
func (s *Store) next() *pb.Config {
	c := proto.Clone(s.Latest()).(*pb.Config)
	c.Num++
	return c
}

func (s *Store) add(c *pb.Config) { s.configs = append(s.configs, c) }

func (s *Store) join(gs []*pb.GroupServers) {
	c := s.next()
	for _, g := range gs {
		i := slices.IndexFunc(c.Groups, func(x *pb.GroupServers) bool { return x.Gid == g.Gid })
		if g.Gid == 0 {
			continue // gid 0 means "unassigned"
		}
		if i >= 0 {
			c.Groups[i].Servers = slices.Clone(g.Servers) // re-join: new server list
		} else {
			c.Groups = append(c.Groups, &pb.GroupServers{Gid: g.Gid, Servers: slices.Clone(g.Servers)})
		}
	}
	slices.SortFunc(c.Groups, func(a, b *pb.GroupServers) int { return int(int64(a.Gid) - int64(b.Gid)) })
	c.Shards = Rebalance(c.Shards, GroupIDs(c))
	s.add(c)
}

func (s *Store) leave(gids []uint64) {
	c := s.next()
	c.Groups = slices.DeleteFunc(c.Groups, func(g *pb.GroupServers) bool { return slices.Contains(gids, g.Gid) })
	c.Shards = Rebalance(c.Shards, GroupIDs(c))
	s.add(c)
}

// move assigns one shard explicitly. A move to an unknown group or of a shard
// that does not exist changes nothing (and creates no configuration).
func (s *Store) move(shard int, gid uint64) {
	if shard < 0 || shard >= NShards || ServersOf(s.Latest(), gid) == nil {
		return
	}
	c := s.next()
	c.Shards[shard] = gid
	s.add(c)
}

// Digest identifies the state for convergence checks.
func (s *Store) Digest() uint64 {
	h := fnv.New64a()
	h.Write(s.Snapshot())
	return h.Sum64()
}

// Snapshot: uvarint #configs, each as bytes(proto); uvarint #sessions (client
// ascending), each: uvarint client, uvarint seq, bytes reply.
func (s *Store) Snapshot() []byte {
	var b []byte
	b = enc.AppendUvarint(b, uint64(len(s.configs)))
	for _, c := range s.configs {
		b = enc.AppendBytes(b, marshal(c))
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = enc.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		ss := s.sessions[id]
		b = enc.AppendUvarint(b, id)
		b = enc.AppendUvarint(b, ss.seq)
		b = enc.AppendBytes(b, ss.reply)
	}
	return b
}

func (s *Store) Restore(data []byte) error {
	r := enc.NewReader(data)
	var configs []*pb.Config
	for n := r.Uvarint(); n > 0 && r.Err == nil; n-- {
		c := &pb.Config{}
		if err := proto.Unmarshal(r.Bytes(), c); err != nil {
			return enc.ErrCorrupt
		}
		configs = append(configs, c)
	}
	sessions := map[uint64]*session{}
	for n := r.Uvarint(); n > 0 && r.Err == nil; n-- {
		id, seq := r.Uvarint(), r.Uvarint()
		sessions[id] = &session{seq: seq, reply: slices.Clone(r.Bytes())}
	}
	if err := r.Done(); err != nil || len(configs) == 0 {
		return enc.ErrCorrupt
	}
	s.configs, s.sessions = configs, sessions
	return nil
}
