package sim

import (
	"os"
	"strconv"
	"testing"

	"github.com/anishathalye/porcupine"
)

// seedCount is how many seeded runs each scenario does: small by default, RAFTKV_SEEDS=300 for the soak.
func seedCount(def int) int {
	if v := os.Getenv("RAFTKV_SEEDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

type totals struct {
	runs, ops, indeterminate, elections, lost, sent, snapshots int
	maxTerm                                                    uint64
	unknown                                                    int
}

func scenario(t *testing.T, defSeeds int, mk func(seed uint64) Config) totals {
	t.Helper()
	var tot totals
	for i := 0; i < seedCount(defSeeds); i++ {
		seed := uint64(i + 1)
		rep := Run(mk(seed))
		tot.runs++
		tot.ops += rep.Completed
		tot.indeterminate += rep.Indeterminate
		tot.elections += rep.Elections
		tot.lost += rep.MessagesLost
		tot.sent += rep.MessagesSent
		tot.snapshots += rep.Snapshots
		tot.maxTerm = max(tot.maxTerm, rep.MaxTerm)
		if rep.Linearizable == porcupine.Unknown {
			tot.unknown++
			t.Errorf("seed %d: the linearizability checker timed out (%d operations)", seed, len(rep.History))
		}
		for _, v := range rep.Violations {
			t.Errorf("seed %d: %s", seed, v)
		}
		if t.Failed() {
			t.Fatalf("stopping at the first failing seed %d (rerun it alone to replay: Run(Config{Seed: %d, ...}))", seed, seed)
		}
	}
	t.Logf("%d runs: %d completed ops, %d indeterminate writes, %d elections, highest term %d, %d/%d messages lost, %d snapshots installed, %d checker timeouts, no violations",
		tot.runs, tot.ops, tot.indeterminate, tot.elections, tot.maxTerm, tot.lost, tot.sent, tot.snapshots, tot.unknown)
	return tot
}

func TestLinearizableHealthy(t *testing.T) {
	t.Parallel()
	tot := scenario(t, 6, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 3, Duration: 10_000}
	})
	if tot.ops == 0 {
		t.Fatal("no operations completed")
	}
}

func TestLinearizableMessageFaults(t *testing.T) {
	t.Parallel()
	scenario(t, 10, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 5, DropRate: 0.15, DupRate: 0.1, MaxDelay: 80}
	})
}

func TestLinearizablePartitions(t *testing.T) {
	t.Parallel()
	scenario(t, 10, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 5, Partitions: true, DropRate: 0.03, DupRate: 0.03, SnapshotEvery: 25}
	})
}

func TestLinearizableCrashes(t *testing.T) {
	t.Parallel()
	scenario(t, 10, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 3, Crashes: true, DropRate: 0.03, SnapshotEvery: 20}
	})
}

func TestLinearizableChaos(t *testing.T) {
	t.Parallel()
	tot := scenario(t, 12, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 5, Partitions: true, Crashes: true, DropRate: 0.05, DupRate: 0.05, MaxDelay: 60, SnapshotEvery: 15}
	})
	if seedCount(12) >= 10 && tot.snapshots == 0 {
		t.Error("no run installed a snapshot on a follower: the catch-up path is not being exercised")
	}
}

// TestLinearizableClockSkew gives every node a clock that runs at a different speed (up to 5x apart). Reads use
// ReadIndex, which needs no clock agreement, so they must stay linearizable; a lease-based read would not.
func TestLinearizableClockSkew(t *testing.T) {
	t.Parallel()
	scenario(t, 10, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 3, MaxSkew: 40, Partitions: true, Crashes: true, DropRate: 0.03, SnapshotEvery: 20}
	})
}

func TestLinearizableMembershipChanges(t *testing.T) {
	t.Parallel()
	scenario(t, 12, func(seed uint64) Config {
		return Config{Seed: seed, Nodes: 3, Membership: true, Partitions: true, Crashes: true, DropRate: 0.03, SnapshotEvery: 20}
	})
}

// TestCheckerDetectsStaleReads proves the checker has teeth: reads served from a node's local state without
// confirming leadership are a classic linearizability bug, and with partitions the checker must catch it.
func TestCheckerDetectsStaleReads(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 30; seed++ {
		rep := Run(Config{Seed: seed, Nodes: 3, Partitions: true, StaleReads: true, Duration: 10_000})
		if rep.Linearizable == porcupine.Illegal {
			t.Logf("seed %d: stale reads caught after %d operations", seed, len(rep.History))
			return
		}
	}
	t.Fatal("30 runs with stale local reads all passed the checker: it would not catch a real bug")
}

// TestDeterministic replays a seed and requires the identical trace: the simulator has no hidden randomness.
func TestDeterministic(t *testing.T) {
	t.Parallel()
	cfg := Config{Seed: 7, Nodes: 5, Partitions: true, Crashes: true, Membership: true, DropRate: 0.05, DupRate: 0.05, SnapshotEvery: 15, Duration: 8_000}
	a, b := Run(cfg), Run(cfg)
	if a.Trace != b.Trace || len(a.History) != len(b.History) || a.MessagesSent != b.MessagesSent || a.Elections != b.Elections {
		t.Fatalf("the same seed gave different runs: %+v vs %+v", summary(a), summary(b))
	}
	cfg.Seed = 8
	if c := Run(cfg); c.Trace == a.Trace {
		t.Fatal("different seeds gave the same trace: the seed is not used")
	}
}

func summary(r Report) [5]uint64 {
	return [5]uint64{r.Trace, uint64(len(r.History)), uint64(r.MessagesSent), uint64(r.Elections), r.MaxTerm}
}
