package shardctrler

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

func req(op pb.OpType, id, seq uint64) *pb.Request {
	return &pb.Request{Op: op, ClientId: id, Seq: seq}
}

func apply(t *testing.T, s *Store, r *pb.Request) *pb.Response {
	t.Helper()
	b, _ := proto.Marshal(r)
	var resp pb.Response
	if err := proto.Unmarshal(s.Apply(b), &resp); err != nil {
		t.Fatal(err)
	}
	return &resp
}

func join(s *Store, id, seq uint64, gids ...uint64) {
	r := req(pb.OpType_OP_JOIN, id, seq)
	for _, g := range gids {
		r.Join = append(r.Join, &pb.GroupServers{Gid: g, Servers: []string{fmt.Sprintf("g%d/n1", g)}})
	}
	b, _ := proto.Marshal(r)
	s.Apply(b)
}

func counts(shards []uint64) map[uint64]int {
	m := map[uint64]int{}
	for _, g := range shards {
		m[g]++
	}
	return m
}

// minMoves is the true minimum number of shards that must change owner when the
// live groups are gids: the shards of dead groups, plus the excess over target
// for the best choice of which groups get the larger target (brute force over
// all subsets, independent of Rebalance's greedy rule).
func minMoves(old []uint64, gids []uint64) int {
	cnt := counts(old)
	free := 0
	for _, g := range old {
		if !slices.Contains(gids, g) {
			free++
		}
	}
	q, r := NShards/len(gids), NShards%len(gids)
	best := 1 << 30
	for mask := 0; mask < 1<<len(gids); mask++ {
		ones := 0
		for i := range gids {
			if mask>>i&1 == 1 {
				ones++
			}
		}
		if ones != r {
			continue
		}
		moved := free
		for i, g := range gids {
			t := q
			if mask>>i&1 == 1 {
				t++
			}
			moved += max(0, cnt[g]-t)
		}
		best = min(best, moved)
	}
	return best
}

func moved(a, b []uint64) int {
	n := 0
	for i := range a {
		if a[i] != b[i] {
			n++
		}
	}
	return n
}

// Property test (SPEC M5 a): 10000 random sequences of Join / Leave / Move.
// After every Join or Leave the assignment is balanced (max - min <= 1, every
// shard on a live group), moves the minimum number of shards, and two stores
// fed the same commands agree byte for byte.
func TestRebalanceProperties(t *testing.T) {
	const seqs = 10000
	for seed := uint64(0); seed < seqs; seed++ {
		rnd := rand.New(rand.NewPCG(seed, 99))
		a, b := New(), New()
		live := []uint64{}
		for step := 0; step < 12; step++ {
			prev := slices.Clone(a.Latest().Shards)
			prevNum := a.Latest().Num
			var r *pb.Request
			kind := rnd.IntN(4)
			switch {
			case kind <= 1 || len(live) == 0: // join 1-3 groups (some may already be live)
				r = req(pb.OpType_OP_JOIN, 1, uint64(step+1))
				for i := rnd.IntN(3); i >= 0; i-- {
					g := uint64(1 + rnd.IntN(7))
					r.Join = append(r.Join, &pb.GroupServers{Gid: g, Servers: []string{fmt.Sprintf("g%d/n1", g)}})
				}
			case kind == 2: // leave 1-2 groups, possibly all
				r = req(pb.OpType_OP_LEAVE, 1, uint64(step+1))
				for i := rnd.IntN(2); i >= 0; i-- {
					r.Leave = append(r.Leave, uint64(1+rnd.IntN(7)))
				}
			default:
				r = req(pb.OpType_OP_MOVE, 1, uint64(step+1))
				r.Shard, r.Gid = uint32(rnd.IntN(NShards+1)), uint64(rnd.IntN(8))
			}
			apply(t, a, r)
			apply(t, b, r)
			cur := a.Latest()
			live = GroupIDs(cur)
			if !slices.IsSorted(live) {
				t.Fatalf("seed %d: groups not sorted", seed)
			}
			if r.Op == pb.OpType_OP_MOVE {
				if cur.Num != prevNum && moved(prev, cur.Shards) > 1 {
					t.Fatalf("seed %d: move changed %d shards", seed, moved(prev, cur.Shards))
				}
				continue
			}
			if cur.Num != prevNum+1 {
				t.Fatalf("seed %d: config number %d after %d", seed, cur.Num, prevNum)
			}
			if len(live) == 0 {
				if !slices.Equal(cur.Shards, make([]uint64, NShards)) {
					t.Fatalf("seed %d: shards owned with no group", seed)
				}
				continue
			}
			c := counts(cur.Shards)
			lo, hi := NShards, 0
			for _, g := range live {
				lo, hi = min(lo, c[g]), max(hi, c[g])
			}
			if hi-lo > 1 || c[0] != 0 {
				t.Fatalf("seed %d step %d: not balanced: %v groups %v", seed, step, c, live)
			}
			if got, want := moved(prev, cur.Shards), minMoves(prev, live); got != want {
				t.Fatalf("seed %d step %d: moved %d shards, minimum is %d (%v -> %v)", seed, step, got, want, prev, cur.Shards)
			}
		}
		if string(a.Snapshot()) != string(b.Snapshot()) {
			t.Fatalf("seed %d: two stores fed the same commands differ", seed)
		}
	}
}

func TestRebalanceBeatsNaive(t *testing.T) {
	// 3 groups hold 6/5/5; a 4th joins: exactly 4 shards move (16/4 each).
	s := New()
	join(s, 1, 1, 1, 2, 3)
	before := slices.Clone(s.Latest().Shards)
	join(s, 1, 2, 4)
	if n := moved(before, s.Latest().Shards); n != 4 {
		t.Fatalf("moved %d shards, want 4", n)
	}
}

func TestQueryAndDedup(t *testing.T) {
	s := New()
	join(s, 7, 1, 1)
	join(s, 7, 1, 2) // retransmission of seq 1 with different content: must be ignored (cached)
	if s.Latest().Num != 1 {
		t.Fatalf("duplicate Join created configuration %d", s.Latest().Num)
	}
	join(s, 7, 2, 2)
	if s.Latest().Num != 2 || len(s.Latest().Groups) != 2 {
		t.Fatalf("second join: %v", s.Latest())
	}
	q := req(pb.OpType_OP_QUERY, 9, 1)
	q.Num = 1
	if resp := apply(t, s, q); resp.Config.Num != 1 || len(resp.Config.Groups) != 1 {
		t.Fatalf("query 1: %v", resp.Config)
	}
	q.Num = -1
	if resp := apply(t, s, q); resp.Config.Num != 2 {
		t.Fatalf("query -1: %v", resp.Config)
	}
	q.Num = 99
	if resp := apply(t, s, q); resp.Config.Num != 2 {
		t.Fatalf("query 99: %v", resp.Config)
	}
	// a stale request (seq below the last) is refused
	if resp := apply(t, s, req(pb.OpType_OP_LEAVE, 7, 1)); resp.Err != pb.Err_STALE {
		t.Fatalf("stale leave: %v", resp.Err)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New()
	join(s, 1, 1, 1, 2, 3)
	r := req(pb.OpType_OP_LEAVE, 1, 2)
	r.Leave = []uint64{2}
	apply(t, s, r)
	snap := s.Snapshot()
	s2 := New()
	if err := s2.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if string(s2.Snapshot()) != string(snap) {
		t.Fatal("snapshot not stable across restore")
	}
	if err := s2.Restore(snap[:len(snap)-1]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}
