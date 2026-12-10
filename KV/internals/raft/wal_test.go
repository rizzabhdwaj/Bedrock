package raft

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestWALReplayAndReplaceSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	open := func() *Node {
		t.Helper()
		n, err := NewWithWAL(8080, "8081", path)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	assertWAL := func(want string) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil || string(data) != want {
			t.Fatalf("WAL = %q, err = %v; want %q", data, err, want)
		}
	}
	n := open()
	apply := func(index, term, prevTerm uint64, command Command) {
		t.Helper()
		entry := Entry{Index: index, Term: term, Command: command}
		req := appendRequest{Term: term, LeaderID: 8081, PrevIndex: index - 1, PrevTerm: prevTerm, Entry: &entry}
		if !n.apply(req).Success || !n.apply(req).Success {
			t.Fatalf("failed to apply or retry entry %+v", entry)
		}
	}
	apply(1, 1, 0, Command{Key: "name", Value: []byte("Rishu")})
	apply(2, 1, 1, Command{Key: "balance", Value: []byte("500")})
	apply(3, 2, 1, Command{Key: "balance", Value: []byte("800")})
	apply(4, 2, 2, Command{Key: "name", Delete: true})
	assertWAL("PUT name Rishu\nPUT balance 500\nPUT balance 800\nDELETE name\n")
	if !n.requestVote(voteRequest{Term: 3, CandidateID: 8081, LastLogTerm: 2, LastLogIndex: 4}).Success {
		t.Fatal("expected vote to be granted")
	}
	wantLog := n.Log()
	n = open()
	if s := n.Snapshot(); !reflect.DeepEqual(s.Log, wantLog) || s.Term != 3 || s.VotedFor != 8081 ||
		len(s.Store) != 1 || string(s.Store["balance"]) != "800" {
		t.Fatalf("unexpected recovered snapshot: %+v", s)
	}
	apply(3, 3, 1, Command{Key: "balance", Value: []byte("900")})
	assertWAL("PUT name Rishu\nPUT balance 500\nPUT balance 900\n")
	n = open()
	if s := n.Snapshot(); len(s.Log) != 3 || s.Log[2].Term != 3 ||
		string(s.Store["balance"]) != "900" || string(s.Store["name"]) != "Rishu" {
		t.Fatalf("unexpected snapshot after replacing the suffix: %+v", s)
	}
}

func TestWALIncompleteTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	n, err := NewWithWAL(8080, "", path)
	if err != nil {
		t.Fatal(err)
	}
	if !n.setHardState(1, 8080) || !n.writeEntry(Entry{Index: 1, Term: 1, Command: Command{Key: "name", Value: []byte("Rishu")}}) {
		t.Fatal("failed to write first entry")
	}
	meta := n.wal.meta
	meta.Terms = append(meta.Terms, 1)
	if err := n.wal.saveMetadata(meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("PUT name Rishu\nDELETE na"), 0600); err != nil {
		t.Fatal(err)
	}
	n, err = NewWithWAL(8080, "", path)
	if err != nil {
		t.Fatal(err)
	}
	if len(n.Log()) != 1 || string(n.Values()["name"]) != "Rishu" {
		t.Fatalf("partial WAL line was replayed: %v", n.Log())
	}
	n.role = leader
	if err := n.Delete(context.Background(), "name"); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "PUT name Rishu\nDELETE name\n" {
		t.Fatalf("WAL after recovering an incomplete tail: %q, %v", data, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := n.Put(context.Background(), Command{Key: "name", Value: []byte("Rishu")}); !errors.Is(err, ErrWAL) {
		t.Fatalf("expected WAL failure, got %v", err)
	}
	if len(n.Log()) != 2 || len(n.Values()) != 0 {
		t.Fatalf("failed write changed the log or store: %v, %v", n.Log(), n.Values())
	}
}
