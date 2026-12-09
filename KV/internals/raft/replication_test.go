package raft

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestReplicationRepairsDivergentFollower(t *testing.T) {
	const leaderID, followerID = 8080, 8081
	primary, err := New(leaderID, strconv.Itoa(followerID))
	if err != nil {
		t.Fatal(err)
	}
	replica, err := New(followerID, strconv.Itoa(leaderID))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	replica.RegisterRPC(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	primary.peers[followerID] = server.URL

	primary.appendCommand(Command{Key: "kept", Value: []byte("original")}, 1)
	primary.appendCommand(Command{Key: "second", Value: []byte("from leader")}, 2)
	primary.term, primary.role = 3, candidate
	primary.votes = map[int]bool{leaderID: true, followerID: true}
	primary.checkMajority()
	replica.appendCommand(Command{Key: "kept", Value: []byte("original")}, 1)
	replica.appendCommand(Command{Key: "kept", Value: []byte("overwritten")}, 1)
	replica.appendCommand(Command{Key: "orphan", Value: []byte("remove me")}, 1)

	// The follower has enough entries, but its second entry doesn't match.
	primary.replicate(context.Background(), followerID, 3)
	progress := primary.Snapshot().Progress[followerID]
	if progress.NextIndex != 2 || progress.MatchIndex != 0 {
		t.Fatalf("leader did not backtrack at the mismatch: %+v", progress)
	}
	primary.replicate(context.Background(), followerID, 3)
	primary.replicate(context.Background(), followerID, 3) // Caught-up heartbeat must not append again.
	progress = primary.Snapshot().Progress[followerID]
	if progress.NextIndex != 3 || progress.MatchIndex != 2 {
		t.Fatalf("leader did not confirm the repaired log: %+v", progress)
	}
	snapshot := replica.Snapshot()
	if len(snapshot.Log) != 2 || snapshot.Log[1].Index != 2 || snapshot.Log[1].Term != 2 ||
		len(snapshot.Store) != 2 || string(snapshot.Store["kept"]) != "original" || string(snapshot.Store["second"]) != "from leader" {
		t.Fatalf("follower did not replace the conflicting log and store state: %+v", snapshot)
	}

	// Simulate the follower losing its in-memory state after those acknowledgments.
	restarted, err := New(followerID, strconv.Itoa(leaderID))
	if err != nil {
		t.Fatal(err)
	}
	restartedMux := http.NewServeMux()
	restarted.RegisterRPC(restartedMux)
	restartedServer := httptest.NewServer(restartedMux)
	defer restartedServer.Close()
	primary.peers[followerID] = restartedServer.URL
	primary.replicate(context.Background(), followerID, 3)
	progress = primary.Snapshot().Progress[followerID]
	if progress.NextIndex != 1 || progress.MatchIndex != 0 {
		t.Fatalf("leader retained stale progress after the follower restarted: %+v", progress)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go primary.Run(ctx)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for primary.Snapshot().Progress[followerID].MatchIndex != 2 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("leader did not retry replication after the follower restarted")
		}
	}
	snapshot = restarted.Snapshot()
	if len(snapshot.Log) != 2 || string(snapshot.Store["kept"]) != "original" || string(snapshot.Store["second"]) != "from leader" {
		t.Fatalf("restarted follower did not catch up: %+v", snapshot)
	}
}
