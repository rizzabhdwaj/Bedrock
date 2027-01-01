package raft

import (
	"path/filepath"
	"testing"
)

func TestInfoExposesTopologyFields(t *testing.T) {
	node, err := New(8080, "8080,8081", filepath.Join(t.TempDir(), "node.wal"))
	if err != nil {
		t.Fatal(err)
	}

	info := node.Info()
	if info.ID != 8080 || info.Role != follower || info.Term != 0 {
		t.Fatalf("unexpected node identity in info: %+v", info)
	}
	if info.HasLeader || info.CommitIndex != 0 || info.LastLogIndex != 0 {
		t.Fatalf("unexpected initial topology state in info: %+v", info)
	}
}
