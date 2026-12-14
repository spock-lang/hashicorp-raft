package raft

import (
	"io"
	"sync"
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
)

// holdingTransport wraps InmemTransport and can pause one in-flight heartbeat
// response after the follower has already processed it, simulating normal
// network response delay.
type holdingTransport struct {
	*InmemTransport

	mu          sync.Mutex
	armHold     bool
	holdTarget  ServerAddress
	heldCh      chan struct{}
	releaseCh   chan struct{}
	blockedFrom map[ServerAddress]bool
}

func (ht *holdingTransport) AppendEntries(id ServerID, target ServerAddress, args *AppendEntriesRequest, resp *AppendEntriesResponse) error {
	ht.mu.Lock()
	if ht.blockedFrom[target] {
		ht.mu.Unlock()
		return io.EOF
	}
	shouldHold := ht.armHold && target == ht.holdTarget && len(args.Entries) == 0
	if shouldHold {
		ht.armHold = false
	}
	heldCh := ht.heldCh
	releaseCh := ht.releaseCh
	ht.mu.Unlock()

	err := ht.InmemTransport.AppendEntries(id, target, args, resp)
	if shouldHold && err == nil && resp.Success {
		close(heldCh)
		<-releaseCh
	}
	return err
}

// TestVerifyLeaderDoesNotAcceptStaleInflightHeartbeat verifies Raft's
// linearizability requirement for VerifyLeader: a heartbeat RPC that was sent
// BEFORE VerifyLeader() was invoked (and whose response was delayed while a
// new leader was elected and committed writes) must NOT satisfy a subsequent
// VerifyLeader() call.
func TestVerifyLeaderDoesNotAcceptStaleInflightHeartbeat(t *testing.T) {
	ids := []ServerID{"n1", "n2", "n3"}
	nodes := make(map[ServerID]*Raft, len(ids))
	rawTrans := make(map[ServerID]*InmemTransport, len(ids))
	wrapTrans := make(map[ServerID]*holdingTransport, len(ids))

	for _, id := range ids {
		_, tr := NewInmemTransport(ServerAddress(id))
		rawTrans[id] = tr
		wrapTrans[id] = &holdingTransport{
			InmemTransport: tr,
			blockedFrom:    make(map[ServerAddress]bool),
		}
	}
	for _, a := range ids {
		for _, b := range ids {
			if a != b {
				rawTrans[a].Connect(ServerAddress(b), rawTrans[b])
			}
		}
	}

	cfgBoot := Configuration{
		Servers: []Server{
			{ID: "n1", Address: "n1", Suffrage: Voter},
			{ID: "n2", Address: "n2", Suffrage: Voter},
			{ID: "n3", Address: "n3", Suffrage: Voter},
		},
	}

	for _, id := range ids {
		c := DefaultConfig()
		c.LocalID = id
		c.HeartbeatTimeout = 300 * time.Millisecond
		c.ElectionTimeout = 300 * time.Millisecond
		c.LeaderLeaseTimeout = 280 * time.Millisecond
		c.CommitTimeout = 10 * time.Millisecond
		c.Logger = hclog.NewNullLogger()
		c.NoLegacyTelemetry = true

		store := NewInmemStore()
		snaps := NewInmemSnapshotStore()
		if err := BootstrapCluster(c, store, store, snaps, wrapTrans[id], cfgBoot); err != nil {
			t.Fatalf("bootstrap %s: %v", id, err)
		}
		r, err := NewRaft(c, &MockFSM{}, store, store, snaps, wrapTrans[id])
		if err != nil {
			t.Fatalf("NewRaft %s: %v", id, err)
		}
		defer r.Shutdown()
		nodes[id] = r
	}

	// 1. Wait for initial leader.
	var oldLeaderID ServerID
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range ids {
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
	if err := oldLeader.Apply([]byte("initial"), 2*time.Second).Error(); err != nil {
		t.Fatalf("initial Apply failed: %v", err)
	}

	var others []ServerID
	for _, id := range ids {
		if id != oldLeaderID {
			others = append(others, id)
		}
	}
	targetPeer := others[0]

	// 2. Arm holdingTransport on oldLeader to pause the response of ONE
	// periodic heartbeat RPC to targetPeer AFTER targetPeer has replied Success=true.
	ht := wrapTrans[oldLeaderID]
	heldCh := make(chan struct{})
	releaseCh := make(chan struct{})
	ht.mu.Lock()
	ht.heldCh = heldCh
	ht.releaseCh = releaseCh
	ht.holdTarget = ServerAddress(targetPeer)
	ht.armHold = true
	ht.mu.Unlock()

	select {
	case <-heldCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting to capture an in-flight heartbeat response")
	}

	// 3. Disconnect oldLeader from ALL peers so NO fresh heartbeat sent from
	// this point onward can possibly reach any follower!
	ht.mu.Lock()
	for _, peer := range others {
		ht.blockedFrom[ServerAddress(peer)] = true
	}
	ht.mu.Unlock()
	for _, peer := range others {
		rawTrans[oldLeaderID].Disconnect(ServerAddress(peer))
		rawTrans[peer].Disconnect(ServerAddress(oldLeaderID))
	}

	// 4. Now invoke VerifyLeader() on the partitioned oldLeader (AFTER the
	// captured heartbeat was sent and AFTER the partition began).
	verifyFuture := oldLeader.VerifyLeader()

	// Give leaderLoop a brief moment to register verifyFuture on repl.notify.
	time.Sleep(15 * time.Millisecond)

	// 5. Release the STALE heartbeat response that was sent BEFORE VerifyLeader()!
	close(releaseCh)

	// VerifyLeader() MUST NOT succeed based on the stale pre-VerifyLeader heartbeat!
	if err := verifyFuture.Error(); err == nil {
		t.Fatalf("LINEARIZABILITY VIOLATION: partitioned leader %s succeeded VerifyLeader() using a stale heartbeat RPC sent BEFORE VerifyLeader() was called!",
			oldLeaderID)
	}
}
