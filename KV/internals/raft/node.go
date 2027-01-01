package raft

import (
	"fmt"
	"log"
	"maps"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rishabh1244/bedrock/internals/storage"
)

const (
	follower  = "Follower"
	candidate = "Candidate"
	leader    = "Leader"

	rpcTimeout = 100 * time.Millisecond
)

type Info struct {
	ID           int    `json:"id"`
	Role         string `json:"role"`
	Term         uint64 `json:"term"`
	LeaderID     int    `json:"leader_id,omitempty"`
	HasLeader    bool   `json:"has_leader"`
	CommitIndex  uint64 `json:"commit_index"`
	LastLogIndex uint64 `json:"last_log_index"`
}

// NodeSnapshot is the JSON representation of a node's local state.
type NodeSnapshot struct {
	ID          int                                 `json:"id"`
	Peers       map[int]string                      `json:"peers"`
	Store       map[string][]byte                   `json:"store"`
	Role        string                              `json:"role"`
	Term        uint64                              `json:"term"`
	VotedFor    int                                 `json:"voted_for"`
	LeaderID    int                                 `json:"leader_id"`
	Deadline    time.Time                           `json:"election_deadline"`
	Votes       map[int]bool                        `json:"votes"`
	Active      map[int]bool                        `json:"active"`
	Log         []Entry                             `json:"log"`
	CommitIndex uint64                              `json:"commit_index"`
	Progress    map[int]ReplicationProgressSnapshot `json:"progress"`
}

type ReplicationProgressSnapshot struct {
	NextIndex  uint64 `json:"next_index"`
	MatchIndex uint64 `json:"match_index"`
}

type replicationProgress struct {
	nextIndex  uint64 // Next log index to send to this follower.
	matchIndex uint64 // Highest log index known to match on this follower.
}

type Node struct {
	id    int
	peers map[int]string
	store *memory.KV_Store

	mu          sync.Mutex
	role        string
	term        uint64
	votedFor    int
	leaderID    int
	deadline    time.Time
	votes       map[int]bool
	active      map[int]bool
	log         []Entry
	commitIndex uint64
	wal         *wal
	walErr      error
	// progress is keyed by peer ID and exists only while this node is leader.
	// Like the log and election state, it is protected by mu.
	progress map[int]replicationProgress

	peerMu  map[int]*sync.Mutex // Serialize append RPCs to each peer.
	client  http.Client
	metrics *nodeMetrics
}

// New restores a WAL-backed node. Ports are node IDs and membership is fixed.
func New(port int, peerPorts, walPath string) (*Node, error) {
	peers := make(map[int]string)
	if peerPorts != "" {
		for _, value := range strings.Split(peerPorts, ",") {
			peer, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil || peer < 1 || peer > 65535 {
				return nil, fmt.Errorf("invalid peer port %q", value)
			}
			if peer != port {
				peers[peer] = "http://127.0.0.1:" + strconv.Itoa(peer)
			}
		}
	}
	metrics := newNodeMetrics()
	w, entries, err := openWAL(walPath, metrics)
	if err != nil {
		return nil, fmt.Errorf("open WAL %q: %w", walPath, err)
	}
	n := &Node{
		id: port, peers: peers, store: memory.New(), role: follower,
		active: make(map[int]bool),
		peerMu: make(map[int]*sync.Mutex, len(peers)),
		wal:    w, log: entries, term: w.meta.Term, votedFor: w.meta.VotedFor,
		commitIndex: w.meta.CommitIndex, metrics: metrics,
	}
	for id := range peers {
		n.peerMu[id] = new(sync.Mutex)
	}
	for _, entry := range entries[:n.commitIndex] {
		n.applyCommand(entry.Command)
	}
	n.resetTimer()
	n.updateMetricsLocked()
	return n, nil
}

func (n *Node) Info() Info {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Info{
		ID: n.id, Role: n.role, Term: n.term, LeaderID: n.leaderID,
		HasLeader: n.leaderID != 0, CommitIndex: n.commitIndex, LastLogIndex: uint64(len(n.log)),
	}
}

// Snapshot copies the node's state under one lock so the store and log agree.
func (n *Node) Snapshot() NodeSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()

	var progress map[int]ReplicationProgressSnapshot
	if n.progress != nil {
		progress = make(map[int]ReplicationProgressSnapshot, len(n.progress))
		for id, peer := range n.progress {
			progress[id] = ReplicationProgressSnapshot{NextIndex: peer.nextIndex, MatchIndex: peer.matchIndex}
		}
	}
	return NodeSnapshot{
		ID: n.id, Peers: maps.Clone(n.peers), Store: n.store.Snapshot(),
		Role: n.role, Term: n.term, VotedFor: n.votedFor, LeaderID: n.leaderID,
		Deadline: n.deadline, Votes: maps.Clone(n.votes), Active: maps.Clone(n.active),
		Log: n.copyLog(), Progress: progress, CommitIndex: n.commitIndex,
	}
}

func (n *Node) Values() map[string][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.store.Snapshot()
}

// The caller holds mu when changing election state after startup.
func (n *Node) resetTimer() {
	n.deadline = time.Now().Add(time.Duration(150+rand.Intn(151)) * time.Millisecond)
}

func (n *Node) observeTerm(term uint64) bool {
	if n.walErr != nil {
		return false
	}
	if term > n.term {
		if !n.setHardState(term, 0) {
			return false
		}
		n.role = follower
		n.setLeaderIDLocked(0)
		n.votes = nil
		n.progress = nil
		n.updateMetricsLocked()
	}
	return true
}

func (n *Node) setHardState(term uint64, vote int) bool {
	if term == n.term && vote == n.votedFor {
		return true
	}
	meta := n.wal.meta
	meta.Term, meta.VotedFor = term, vote
	if err := n.wal.saveMetadata(meta); err != nil {
		n.failWAL(err)
		return false
	}
	n.term, n.votedFor = term, vote
	n.updateMetricsLocked()
	return true
}

func (n *Node) setLeaderIDLocked(id int) {
	if n.leaderID != 0 && id != 0 && n.leaderID != id {
		n.metrics.leaderChanges.Inc()
	}
	n.leaderID = id
	n.updateMetricsLocked()
}

// Stop participating until restart if disk and memory may have diverged.
func (n *Node) failWAL(err error) {
	n.walErr = err
	n.role, n.leaderID = follower, 0
	n.votes, n.progress = nil, nil
	n.updateMetricsLocked()
	log.Printf("node %d stopped participating in Raft: WAL: %v", n.id, err)
}
