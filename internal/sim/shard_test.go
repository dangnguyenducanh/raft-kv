package sim

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dangnguyenducanh/raft-kv/internal/linz"
)

// runSharded runs one multi-group simulation and checks its history.
func runShardedChecked(p Params) kvRun {
	p.Sharded = true
	r := Run(p)
	out := kvRun{Result: r, verdict: linz.Ok}
	if r.Failure != nil {
		return out
	}
	t0 := time.Now()
	v, info := linz.Check(r.History, 30*time.Second)
	out.verdict, out.checkMs = v, float64(time.Since(t0).Microseconds())/1000
	if v == linz.Illegal {
		dir := filepath.Join(repoRoot(), "results", "raw", "failures")
		_ = os.MkdirAll(dir, 0o755)
		base := filepath.Join(dir, fmt.Sprintf("sharded_%s_seed%d_snap%d", p.Profile, p.Seed, p.SnapBytes))
		_ = linz.WriteJSON(base+".json", r.History)
		_ = linz.Visualize(info, base+".html")
	}
	return out
}

func runShardedMany(ps []Params) []kvRun {
	out := make([]kvRun, len(ps))
	done := make(chan struct{})
	next := make(chan int)
	for w := 0; w < workers(); w++ {
		go func() {
			for i := range next {
				out[i] = runShardedChecked(ps[i])
			}
			done <- struct{}{}
		}()
	}
	for i := range ps {
		next <- i
	}
	close(next)
	for w := 0; w < workers(); w++ {
		<-done
	}
	return out
}

func shardParams(seeds int) []Params {
	var ps []Params
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		for _, p := range ShardProfiles {
			// every fourth seed never compacts, so both paths of the shard state machine's snapshot are exercised
			snap := tinySnapshot
			if seed%4 == 0 {
				snap = noCompaction
			}
			ps = append(ps, Params{Seed: seed, Profile: p, SnapBytes: snap})
		}
	}
	return ps
}

// TestShardedLinearizable: SPEC M5 b and c. Controller group of 3 plus three
// replica groups of 3, Join / Leave / Move while 5-8 clients run, crashes,
// partitions and message loss in the fault profiles. Every history is checked
// by Porcupine (it ends with a read of every key after all faults have
// healed, so an acknowledged write that was lost in a migration shows up as a
// non-linearizable history), and the run's own checkers watch shard ownership
// (no shard served by two groups at one configuration number) and convergence.
func TestShardedLinearizable(t *testing.T) {
	seeds := envInt("RAFTKV_SHARD_SEEDS", 4)
	ps := shardParams(seeds)
	rs := runShardedMany(ps)
	ok, illegal, unknown, withMigration, total := 0, 0, 0, 0, 0
	migrations, configs := 0, 0
	for i, r := range rs {
		total++
		p := ps[i]
		switch {
		case r.Failure != nil:
			t.Errorf("%s seed %d snap %d: %s\n  reproduce: RAFTKV_REPLAY_SHARD=%s:%d:%d go test ./internal/sim -run TestReplayShard -v -count=1", p.Profile, p.Seed, p.SnapBytes, r.Failure, p.Profile, p.Seed, p.SnapBytes)
			continue
		case r.verdict == linz.Illegal:
			illegal++
			t.Errorf("%s seed %d snap %d: history is NOT linearizable (see results/raw/failures)", p.Profile, p.Seed, p.SnapBytes)
		case r.verdict == linz.Unknown:
			unknown++
			t.Errorf("%s seed %d snap %d: Porcupine timed out", p.Profile, p.Seed, p.SnapBytes)
		default:
			ok++
		}
		if r.Stats.Migrations > 0 {
			withMigration++
		}
		migrations += r.Stats.Migrations
		configs += r.Stats.Configs
	}
	t.Logf("TOTAL %d sharded histories (%d seeds x %d profiles): Ok %d, Illegal %d, Unknown %d; runs with >= 1 completed migration: %d (%.1f%%); %d shard installs and %d configurations in total",
		total, seeds, len(ShardProfiles), ok, illegal, unknown, withMigration, 100*float64(withMigration)/float64(total), migrations, configs)
	if float64(withMigration) < 0.9*float64(total) {
		t.Errorf("only %d of %d runs completed a migration (SPEC: >= 90%%)", withMigration, total)
	}
	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		return
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "sharded_linearizability.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"kind", "seed", "profile", "nodes", "snapshot_threshold_bytes", "ops", "keys", "configs", "reconfig_ops", "migrations",
		"compactions", "snapshots_installed", "result", "checker_ms"})
	for i, r := range rs {
		p := ps[i]
		w.Write([]string{"sharded-sim", strconv.FormatUint(p.Seed, 10), string(p.Profile), strconv.Itoa(r.Nodes), strconv.Itoa(p.SnapBytes),
			strconv.Itoa(len(r.History)), strconv.Itoa(r.Keys), strconv.Itoa(r.Stats.Configs), strconv.Itoa(r.Stats.Reconfigs), strconv.Itoa(r.Stats.Migrations),
			strconv.Itoa(r.Stats.Compactions), strconv.Itoa(r.Stats.SnapsInst), string(r.verdict), strconv.FormatFloat(r.checkMs, 'f', 2, 64)})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote results/sharded_linearizability.csv (%d rows)", len(rs))
}

// TestReplayShard replays one sharded run: RAFTKV_REPLAY_SHARD=<profile>:<seed>:<snapBytes>[:own].
func TestReplayShard(t *testing.T) {
	spec := os.Getenv("RAFTKV_REPLAY_SHARD")
	if spec == "" {
		t.Skip("set RAFTKV_REPLAY_SHARD=<profile>:<seed>:<snapBytes>")
	}
	parts := strings.Split(spec, ":")
	seed, _ := strconv.ParseUint(parts[1], 10, 64)
	snap, _ := strconv.Atoi(parts[2])
	r := runShardedChecked(Params{Seed: seed, Profile: Profile(parts[0]), SnapBytes: snap, OwnKeys: len(parts) > 3 && parts[3] == "own"})
	t.Logf("history %d ops, verdict %s, stats %+v", len(r.History), r.verdict, r.Stats)
	if r.Failure != nil {
		t.Fatalf("%s\n%s", r.Failure, r.Trace)
	}
	if r.verdict != linz.Ok {
		t.Fatalf("verdict %s", r.verdict)
	}
}

// TestShardedDeterminism: the same seed gives the same trace hash and history.
func TestShardedDeterminism(t *testing.T) {
	n := envInt("RAFTKV_SHARD_DET_SEEDS", 6)
	for seed := uint64(1); seed <= uint64(n); seed++ {
		p := Params{Seed: seed, Profile: ShardProfiles[int(seed)%len(ShardProfiles)], SnapBytes: tinySnapshot, Sharded: true}
		a, b := Run(p), Run(p)
		if a.TraceHash != b.TraceHash || len(a.History) != len(b.History) {
			t.Fatalf("seed %d profile %s: two runs differ (hash %x vs %x, history %d vs %d)", seed, p.Profile, a.TraceHash, b.TraceHash, len(a.History), len(b.History))
		}
	}
}

// TestMigrationNoLoss: SPEC M5 c, directly. Every client Puts increasing values
// to its own key while shards move; after the final heal each key must hold
// exactly the last value acknowledged to its client (checked by the run itself,
// not by Porcupine). The ownership checker (no shard served by two groups at
// one configuration number, serving group = the controller's assignment) runs
// in every sharded run.
func TestMigrationNoLoss(t *testing.T) {
	seeds := envInt("RAFTKV_SHARD_SEEDS", 4)
	var ps []Params
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		for _, p := range ShardProfiles {
			ps = append(ps, Params{Seed: seed, Profile: p, SnapBytes: tinySnapshot, Sharded: true, OwnKeys: true})
		}
	}
	out := make([]Result, len(ps))
	done := make(chan struct{})
	next := make(chan int)
	for w := 0; w < workers(); w++ {
		go func() {
			for i := range next {
				out[i] = Run(ps[i])
			}
			done <- struct{}{}
		}()
	}
	for i := range ps {
		next <- i
	}
	close(next)
	for w := 0; w < workers(); w++ {
		<-done
	}
	migs := 0
	for i, r := range out {
		if r.Failure != nil {
			t.Errorf("%s seed %d: %s", ps[i].Profile, ps[i].Seed, r.Failure)
		}
		migs += r.Stats.Migrations
	}
	t.Logf("%d runs, %d shard installs: every acknowledged Put was readable after the migrations", len(ps), migs)
	if os.Getenv("RAFTKV_WRITE_RESULTS") == "1" {
		failures := 0
		for _, r := range out {
			if r.Failure != nil {
				failures++
			}
		}
		line := fmt.Sprintf("runs,failures,shard_installs\n%d,%d,%d\n", len(ps), failures, migs)
		if err := os.WriteFile(filepath.Join(repoRoot(), "results", "migration_noloss.csv"), []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
