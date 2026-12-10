//go:build mutants

package sim

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/linz"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
)

var mutantDesc = map[string]string{
	"M1":  "votedFor not persisted",
	"M2":  "currentTerm not persisted",
	"M3":  "leader commits an earlier-term entry by counting replicas (Figure 8)",
	"M4":  "follower truncates its log on every AppendEntries, match or not",
	"M5":  "responses released before the fsync completes",
	"M6":  "vote granted without the up-to-date check",
	"M7":  "no (client_id, seq) deduplication in the state machine",
	"M8":  "InstallSnapshot always discards the log suffix",
	"M9":  "Get served from the leader's local map without the log",
	"M10": "client sessions are not transferred with a migrating shard",
	"M12": "a migrating shard is installed without its data",
	"M11": "a shard that moved away keeps serving requests (BePulling is not frozen)",
}

// kvMutants are searched with the KV workload and Porcupine (and every safety
// checker); M1-M6 with the Raft safety suite as in step 1.
var kvMutants = map[string]bool{"M7": true, "M8": true, "M9": true}

// shardMutants are searched with the multi-group simulator.
var shardMutants = map[string]bool{"M10": true, "M11": true, "M12": true}

func testOf(class string) string {
	for _, st := range safetyTests {
		for _, c := range st.classes {
			if c == class {
				return st.name
			}
		}
	}
	return class
}

// TestMutantsDetected runs the simulator against deliberately broken Raft
// variants (go test -tags mutants) and records how many seeds it needed to
// notice each one. A mutant that survives 500 seeds means the tests are too
// weak.
func TestMutantsDetected(t *testing.T) {
	const maxSeeds = 500
	type row struct {
		mutant, desc, test, class, profile string
		seed                               uint64
		runs                               int
		detected                           bool
	}
	var rows []row
	defer func() { raft.Mutant = "" }()
	// RAFTKV_MUTANT_ONLY=M3 and RAFTKV_NO_FIGURE8=1 narrow the sweep; the latter
	// shows what the five random profiles alone detect (see PROGRESS.md).
	profiles := Profiles
	if os.Getenv("RAFTKV_NO_FIGURE8") == "1" {
		profiles = Profiles[:len(Profiles)-1]
	}
	for _, m := range []string{"M1", "M2", "M3", "M4", "M5", "M6", "M7", "M8", "M9", "M10", "M11", "M12"} {
		if only := os.Getenv("RAFTKV_MUTANT_ONLY"); only != "" && only != m {
			continue
		}
		raft.Mutant = m
		rw := row{mutant: m, desc: mutantDesc[m]}
		const chunk = 10
		profs := profiles
		if kvMutants[m] {
			profs = KVProfiles
		}
		if shardMutants[m] {
			profs = ShardProfiles
		}
	search:
		for lo := 1; lo <= maxSeeds; lo += chunk {
			var ps []Params
			for seed := lo; seed < lo+chunk && seed <= maxSeeds; seed++ {
				for _, p := range profs {
					ps = append(ps, Params{Seed: uint64(seed), Profile: p, SnapBytes: tinySnapshot})
				}
			}
			var rs []kvRun
			if shardMutants[m] {
				rs = runShardedMany(ps)
			} else if kvMutants[m] {
				rs = runKVMany(ps)
			} else {
				for _, r := range runMany(ps) {
					rs = append(rs, kvRun{Result: r, verdict: linz.Ok})
				}
			}
			for i, r := range rs {
				switch {
				case r.Failure != nil:
					rw.class, rw.test = r.Failure.Class, testOf(r.Failure.Class)
				case r.verdict == linz.Illegal:
					rw.class, rw.test = "NotLinearizable", "TestLinearizableKV"
				default:
					continue
				}
				if shardMutants[m] {
					rw.test = "TestShardedLinearizable"
				}
				rw.detected = true
				rw.seed, rw.profile = r.Params.Seed, string(r.Params.Profile)
				rw.runs = (lo-1)*len(profs) + i + 1
				break search
			}
		}
		if !rw.detected {
			t.Errorf("mutant %s (%s) survived %d seeds x %d profiles", m, rw.desc, maxSeeds, len(profiles))
		} else {
			t.Logf("%s (%s): detected by %s (%s) at seed %d profile %s after %d runs", m, rw.desc, rw.test, rw.class, rw.seed, rw.profile, rw.runs)
		}
		rows = append(rows, rw)
	}
	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		return
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "mutants.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"mutant", "bug", "detected", "detecting_test", "failure_class", "first_seed", "profile", "runs_until_detection", "seed_budget"})
	for _, r := range rows {
		w.Write([]string{r.mutant, r.desc, strconv.FormatBool(r.detected), r.test, r.class, strconv.FormatUint(r.seed, 10), r.profile,
			strconv.Itoa(r.runs), strconv.Itoa(maxSeeds)})
	}
	w.Flush()
}
