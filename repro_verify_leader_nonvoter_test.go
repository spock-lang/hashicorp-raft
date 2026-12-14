package raft

import (
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
)

// TestVerifyLeaderDoesNotCountNonvoters verifies that VerifyLeader only counts
// votes from Voters in the configuration and cannot succeed by receiving
// heartbeat acknowledgements from Nonvoter replicas while partitioned from all
// other voters.
func TestVerifyLeaderDoesNotCountNonvoters(t *testing.T) {
	ids := []ServerID{"n1", "n2", "n3", "n4"}
	nodes := make(map[ServerID]*Raft, len(ids))
	trans := make(map[ServerID]*InmemTransport, len(ids))

	for _, id := range ids {
		_, tr := NewInmemTransport(ServerAddress(id))
		trans[id] = tr
	}
	for _, a := range ids {
		for _, b := range ids {
			if a != b {
				trans[a].Connect(ServerAddress(b), trans[b])
			}
		}
	}

	// 3 voters (n1, n2, n3) + 1 nonvoter (n4)
	cfgBoot := Configuration{
		Servers: []Server{
			{ID: "n1", Address: "n1", Suffrage: Voter},
			{ID: "n2", Address: "n2", Suffrage: Voter},
			{ID: "n3", Address: "n3", Suffrage: Voter},
			{ID: "n4", Address: "n4", Suffrage: Nonvoter},
		},
	}

	for _, id := range ids {
		c := DefaultConfig()
		c.LocalID = id
		c.HeartbeatTimeout = 200 * time.Millisecond
		c.ElectionTimeout = 200 * time.Millisecond
		c.LeaderLeaseTimeout = 180 * time.Millisecond
		c.CommitTimeout = 10 * time.Millisecond
		c.Logger = hclog.NewNullLogger()
		c.NoLegacyTelemetry = true

		store := NewInmemStore()
		snaps := NewInmemSnapshotStore()
		if err := BootstrapCluster(c, store, store, snaps, trans[id], cfgBoot); err != nil {
			t.Fatalf("bootstrap %s: %v", id, err)
		}
		r, err := NewRaft(c, &MockFSM{}, store, store, snaps, trans[id])
		if err != nil {
			t.Fatalf("NewRaft %s: %v", id, err)
		}
		defer r.Shutdown()
		nodes[id] = r
	}

	// Wait for an initial leader among voters {n1, n2, n3}.
	var oldLeaderID ServerID
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range []ServerID{"n1", "n2", "n3"} {
			if nodes[id].State() == Leader {
				oldLeaderID = id
				break
			}
		}
		if oldLeaderID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if oldLeaderID == "" {
		t.Fatal("timed out waiting for initial leader")
	}
	oldLeader := nodes[oldLeaderID]

	// Ensure cluster is committed and stable before partitioning.
	if err := oldLeader.Apply([]byte("before-partition"), 2*time.Second).Error(); err != nil {
		t.Fatalf("initial Apply failed: %v", err)
	}

	// Partition {oldLeader, n4(Nonvoter)} from ALL other voters.
	otherVoters := make([]ServerID, 0, 2)
	for _, id := range []ServerID{"n1", "n2", "n3"} {
		if id != oldLeaderID {
			otherVoters = append(otherVoters, id)
		}
	}
	sideA := []ServerID{oldLeaderID, "n4"}
	for _, a := range sideA {
		for _, b := range otherVoters {
			trans[a].Disconnect(ServerAddress(b))
			trans[b].Disconnect(ServerAddress(a))
		}
	}

	// Allow any already-in-flight in-memory RPCs sent before Disconnect to finish.
	time.Sleep(15 * time.Millisecond)

	// VerifyLeader() on the partitioned leader MUST fail (cannot reach a quorum
	// of voters; Nonvoter n4's heartbeat must not count as a voter vote).
	err := oldLeader.VerifyLeader().Error()
	if err == nil {
		t.Fatalf("LINEARIZABILITY VIOLATION: partitioned leader %s succeeded VerifyLeader() with 0 other voters reachable by counting Nonvoter n4's heartbeat!",
			oldLeaderID)
	}
}
