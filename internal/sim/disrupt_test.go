package sim

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// TestPreVoteDisruption is experiment E9: without PreVote a follower that was
// isolated for 10 s and comes back with a much higher term makes the healthy
// leader step down. The test checks that the run stays safe (all checkers) and
// reports how often the leader was disturbed. It does not assert a rate: the
// number is the result (results/prevote_disruption.csv, RAFTKV_WRITE_RESULTS=1).
func TestPreVoteDisruption(t *testing.T) {
	seeds := envInt("RAFTKV_DISRUPT_SEEDS", 20)
	var ps []Params
	for s := 1; s <= seeds; s++ {
		ps = append(ps, Params{Seed: uint64(s), Profile: Disrupt})
	}
	rs := runMany(ps)
	var rows [][]string
	bumped, changed, ran := 0, 0, 0
	for i, r := range rs {
		if r.Failure != nil {
			t.Errorf("seed %d: %s", ps[i].Seed, r.Failure)
			continue
		}
		if r.Stats.DisruptRan != 1 {
			t.Errorf("seed %d: scenario did not run", ps[i].Seed)
			continue
		}
		ran++
		if r.Stats.DisruptTermBump > 0 {
			bumped++
		}
		changed += r.Stats.DisruptLeaderChanged
		rows = append(rows, []string{strconv.FormatUint(ps[i].Seed, 10), strconv.Itoa(r.Nodes), strconv.Itoa(r.Stats.DisruptVictimTerms),
			strconv.Itoa(r.Stats.DisruptTermBump), strconv.Itoa(r.Stats.DisruptLeaderChanged)})
	}
	t.Logf("%d runs, scenario ran in %d, term raised after the heal in %d, leader replaced in %d", len(ps), ran, bumped, changed)
	if os.Getenv("RAFTKV_WRITE_RESULTS") != "1" {
		return
	}
	f, err := os.Create(filepath.Join(repoRoot(), "results", "prevote_disruption.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"seed", "nodes", "victim_terms_climbed", "term_bump_after_heal", "leader_changed"})
	w.WriteAll(rows)
	w.Flush()
}
