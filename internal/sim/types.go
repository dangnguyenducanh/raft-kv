package sim

import "github.com/anishathalye/porcupine"

// Profile selects which faults a run injects. Every seed is run under every
// profile (the node count alternates with the seed's parity).
type Profile string

const (
	Calm       Profile = "calm"       // no faults: sanity
	Lossy      Profile = "lossy"      // drop / duplicate / reorder / latency spikes only
	Partitions Profile = "partitions" // partitions only
	Crashes    Profile = "crashes"    // crashes, restarts, power loss, pauses only
	Chaos      Profile = "chaos"      // everything, plus clock skew
	// Figure8 is a scripted nemesis (5 nodes, one entry per AppendEntries): the
	// interleaving of Figure 8 of the paper, repeated with seeded timing. Random
	// faults almost never line up like that, so this is what exercises the
	// "only commit entries of the current term by counting" rule.
	Figure8 Profile = "figure8"
)

var Profiles = []Profile{Calm, Lossy, Partitions, Crashes, Chaos, Figure8}

// Catchup is the scripted snapshot scenario of step 2 (KV mode only): one
// follower is cut off while the leader compacts its log past it, then
// reconnected; it must catch up through InstallSnapshot.
const Catchup Profile = "catchup"

// Disrupt is the scripted experiment E9 (Raft runs only): one follower is cut
// off for 10 s and reconnected; the result is how much its inflated term
// disturbs the healthy leader (no PreVote in this implementation).
const Disrupt Profile = "disrupt"

// KVProfiles are the profiles of the KV runs: the six of the safety suite plus Catchup.
var KVProfiles = []Profile{Calm, Lossy, Partitions, Crashes, Chaos, Figure8, Catchup}

type profileCfg struct {
	lossy, partitions, crashes, pauses, skew bool
}

func (p Profile) cfg() profileCfg {
	switch p {
	case Lossy:
		return profileCfg{lossy: true}
	case Partitions:
		return profileCfg{partitions: true}
	case Crashes:
		return profileCfg{crashes: true, pauses: true}
	case Chaos:
		return profileCfg{lossy: true, partitions: true, crashes: true, pauses: true, skew: true}
	}
	return profileCfg{}
}

// Params fully describes a run.
type Params struct {
	Seed    uint64
	Profile Profile
	// Nodes defaults to 3 for odd seeds and 5 for even seeds.
	Nodes int
	// KV runs the key-value service with Porcupine-checkable client histories
	// instead of the opaque-command workload of the Raft safety suite.
	KV bool
	// Sharded runs the multi-group topology of SPEC M5 (controller + 3 replica
	// groups) with a sharded KV workload instead of one group.
	Sharded bool
	// OwnKeys (sharded runs): instead of the shared random workload every client
	// Puts increasing values to a key of its own, and the final check demands
	// that each key holds exactly the last value its client had acknowledged.
	// A direct "no acknowledged write is lost in a migration" test that does not
	// rely on Porcupine.
	OwnKeys bool
	// SnapBytes is the log size above which a KV replica snapshots (the
	// simulator uses 4096; 0 = never compact).
	SnapBytes int
}

func (p Params) nodes() int {
	if p.Profile == Figure8 {
		return 5
	}
	if p.Nodes != 0 {
		return p.Nodes
	}
	if p.Seed%2 == 1 {
		return 3
	}
	return 5
}

// Stats are the counters reported in results/safety.csv.
type Stats struct {
	Events      int
	Messages    int
	Drops       int // lost by the network (random loss, partitions, dead receiver)
	Dups        int
	Crashes     int
	PowerLosses int
	Partitions  int
	Pauses      int
	Elections   int // campaigns started
	LeaderTerms int // distinct terms that had a leader
	Commits     int // highest committed index seen
	Compactions int
	SnapsSent   int
	SnapsInst   int // snapshots installed from a leader
	Completed   int // client commands completed
	Fig8Rounds  int // scripted Figure 8 rounds that ran to the end

	KVOps        int // KV operations completed (history length)
	KVRetried    int // operations that needed more than one attempt
	KVRetryCross int // retried operations during which a new leader was elected

	SnapSuffixKept int // InstallSnapshot messages that arrived at a follower holding log entries beyond the snapshot (Fig.13 rule 6 case)

	Migrations int // distinct (config, shard) installs in a sharded run
	Configs    int // configurations the controller created
	Reconfigs  int // Join/Leave/Move operations completed by the driver

	DisruptRan           int // 1 if the E9 scenario ran to its measurement
	DisruptVictimTerms   int // terms the cut-off follower climbed while isolated
	DisruptTermBump      int // highest term 5 s after the heal minus the term before the cut
	DisruptLeaderChanged int // 1 if the node leading 5 s after the heal is not the one before the cut

	CatchupRan       int // 1 if the catch-up scenario ran: every other node had compacted past the cut-off follower
	CatchupInstalled int // snapshots the cut-off follower installed
}

// Result is what one run reports.
type Result struct {
	Params    Params
	Nodes     int
	Failure   *Failure
	TraceHash uint64
	Stats     Stats
	Trace     string // last events, only filled when the run failed
	VirtualMs int64
	// History of the KV operations (KV runs); every operation completed.
	History []porcupine.Operation
	Keys    int
}
