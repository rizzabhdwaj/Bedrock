package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rishabh1244/bedrock/internals/raft"
)

func TestKVHTTP(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	node, err := raft.NewWithWAL(8080, "", path)
	if err != nil {
		t.Fatal(err)
	}
	handler := newHandler(node)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go node.Run(ctx)

	get := func() map[string][]byte {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/kv", nil))
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("GET /kv: status %d, headers %v", response.Code, response.Header())
		}
		var values map[string][]byte
		if err := json.Unmarshal(response.Body.Bytes(), &values); err != nil || values == nil {
			t.Fatalf("GET /kv: expected a JSON object, got %q (error: %v)", response.Body, err)
		}
		return values
	}
	put := func(value []byte, wantStatus int) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/kv/example", bytes.NewReader(value)))
		if response.Code != wantStatus {
			t.Fatalf("PUT /kv/example: got status %d, want %d", response.Code, wantStatus)
		}
	}

	if values := get(); len(values) != 0 {
		t.Fatalf("expected empty initial store, got %v", values)
	}
	waitFor(t, "single-node election", func() bool { return node.Info().Role == "Leader" })

	put([]byte("first"), http.StatusNoContent)
	if values := get(); len(values) != 1 || string(values["example"]) != "first" {
		t.Fatalf("expected one stored value, got %v", values)
	}

	binaryValue := []byte{0x00, 0xff}
	put(binaryValue, http.StatusNoContent)
	put(make([]byte, raft.MaxValueSize+1), http.StatusRequestEntityTooLarge)
	if values := get(); len(values) != 1 || !bytes.Equal(values["example"], binaryValue) {
		t.Fatalf("expected the replacement binary value to survive a rejected PUT, got %v", values)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodDelete, "/kv/example", nil))
	if response.Code != http.StatusNoContent || len(get()) != 0 {
		t.Fatalf("DELETE /kv/example: got status %d, store %v", response.Code, get())
	}
	cancel()
	restarted, err := raft.NewWithWAL(8080, "", path)
	if err != nil {
		t.Fatal(err)
	}
	if entries := restarted.Log(); len(entries) != 3 || !bytes.Equal(entries[1].Command.Value, binaryValue) ||
		!entries[2].Command.Delete || len(restarted.Values()) != 0 {
		t.Fatalf("unexpected recovered log or store: %v, %v", entries, restarted.Values())
	}
}

func TestFiveNodeCluster(t *testing.T) {
	servers := make([]*httptest.Server, 5)
	ports := make([]string, len(servers))
	for i := range servers {
		servers[i] = httptest.NewUnstartedServer(nil)
		t.Cleanup(servers[i].Close)
		_, port, err := net.SplitHostPort(servers[i].Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		ports[i] = port
	}
	nodes := make([]*raft.Node, len(servers))
	stop := make([]context.CancelFunc, len(servers))
	for i, server := range servers {
		port, err := strconv.Atoi(ports[i])
		if err != nil {
			t.Fatal(err)
		}
		node, err := raft.NewWithWAL(port, strings.Join(ports, ","), filepath.Join(t.TempDir(), "node.wal"))
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = node
		server.Config.Handler = newHandler(node)
		server.Start()
		ctx, cancel := context.WithCancel(context.Background())
		stop[i] = cancel
		t.Cleanup(cancel)
		go node.Run(ctx)
	}

	findLeader := func(skip int, previousTerm uint64) int {
		t.Helper()
		index := -1
		waitFor(t, "cluster to agree on a leader", func() bool {
			var elected raft.Info
			for i, node := range nodes {
				info := node.Info()
				if i != skip && info.Role == "Leader" {
					if elected.ID != 0 || info.Term <= previousTerm {
						return false
					}
					elected, index = info, i
				}
			}
			if elected.ID == 0 {
				return false
			}
			for i, node := range nodes {
				if info := node.Info(); i != skip && (info.LeaderID != elected.ID || info.Term != elected.Term) {
					return false
				}
			}
			return true
		})
		return index
	}
	put := func(index int, value string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPut, servers[index].URL+"/kv/greeting", strings.NewReader(value))
		if err != nil {
			t.Fatal(err)
		}
		client := http.Client{Timeout: 2 * time.Second}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			t.Fatalf("PUT to node %d: got %s", index, response.Status)
		}
	}

	first := findLeader(-1, 0)
	firstTerm := nodes[first].Info().Term
	put((first+1)%len(nodes), "hello")
	client := http.Client{Timeout: 2 * time.Second}
	getSnapshot := func(i int) raft.NodeSnapshot {
		t.Helper()
		response, err := client.Get(servers[i].URL + "/node")
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/json" {
			t.Fatalf("node %d GET /node: status %s, headers %v", i, response.Status, response.Header)
		}
		var snapshot raft.NodeSnapshot
		if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	for i := range servers {
		snapshot := getSnapshot(i)
		if strconv.Itoa(snapshot.ID) != ports[i] || strconv.Itoa(snapshot.LeaderID) != ports[first] || snapshot.Term != firstTerm || snapshot.Deadline.IsZero() {
			t.Fatalf("node %d: unexpected election state: %+v", i, snapshot)
		}
		if len(snapshot.Peers) != len(servers)-1 || (i == first && len(snapshot.Progress) != len(snapshot.Peers)) {
			t.Fatalf("node %d: unexpected peers or progress: %v, %v", i, snapshot.Peers, snapshot.Progress)
		}
		if i == first {
			for peer, progress := range snapshot.Progress {
				if progress.MatchIndex != 1 || progress.NextIndex != 2 {
					t.Fatalf("peer %d: unexpected progress after the first write: %+v", peer, progress)
				}
			}
		}
		entries := snapshot.Log
		if len(entries) != 1 || entries[0].Term != firstTerm || entries[0].Command.Key != "greeting" ||
			string(entries[0].Command.Value) != "hello" || string(snapshot.Store["greeting"]) != "hello" {
			t.Fatalf("node %d did not apply the forwarded write: log %v, store %v", i, entries, snapshot.Store)
		}
	}

	stop[first]()
	servers[first].Close()
	next := findLeader(first, firstTerm)
	put(next, "after failover")
	for i, node := range nodes {
		if i != first && string(node.Values()["greeting"]) != "after failover" {
			t.Fatalf("node %d did not apply the write after failover", i)
		}
	}
}

func waitFor(t *testing.T, description string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
