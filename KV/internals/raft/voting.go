package raft

import (
	"context"
	"log"
	"time"
)

type voteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  int    `json:"candidate_id"`
	LastLogTerm  uint64 `json:"last_log_term"`
	LastLogIndex uint64 `json:"last_log_index"`
}

type heartbeatRequest struct {
	Term     uint64 `json:"term"`
	LeaderID int    `json:"leader_id"`
}

func (n *Node) requestVote(req voteRequest) rpcResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.peers[req.CandidateID]; !ok {
		return rpcResponse{Term: n.term}
	}
	n.observeTerm(req.Term)
	last := n.lastEntry()
	fresh := req.LastLogTerm > last.Term ||
		(req.LastLogTerm == last.Term && req.LastLogIndex >= last.Index)
	granted := req.Term == n.term && fresh && (n.votedFor == 0 || n.votedFor == req.CandidateID)
	if granted {
		n.votedFor = req.CandidateID
		n.resetTimer()
	}
	return rpcResponse{Term: n.term, Success: granted}
}

func (n *Node) heartbeat(req heartbeatRequest) rpcResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.peers[req.LeaderID]; !ok {
		return rpcResponse{Term: n.term}
	}
	n.observeTerm(req.Term)
	if req.Term < n.term {
		return rpcResponse{Term: n.term}
	}
	n.role = follower
	n.leaderID = req.LeaderID
	n.votes = nil
	n.progress = nil
	n.resetTimer()
	return rpcResponse{Term: n.term, Success: true}
}

func (n *Node) checkMajority() {
	if n.role == candidate && len(n.votes) > (len(n.peers)+1)/2 {
		n.role = leader
		n.leaderID = n.id
		nextIndex := n.lastEntry().Index + 1
		n.progress = make(map[int]replicationProgress, len(n.peers))
		for id := range n.peers {
			n.progress[id] = replicationProgress{nextIndex: nextIndex}
		}
		log.Printf("Leader elected: node %d, term %d", n.id, n.term)
	}
}

func (n *Node) Run(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.tick(ctx)
		}
	}
}
//once elected sends heartbeats 
func (n *Node) tick(ctx context.Context) {
	n.mu.Lock()
	defer n.mu.Unlock()
	path := "/raft/heartbeat"
	var request any = heartbeatRequest{Term: n.term, LeaderID: n.id}
	if n.role != leader {
		// if this node dosent recieves hearbeat from a leader it inc the term and declare itself as candidate 

		if time.Now().Before(n.deadline) {
			return
		}
		n.term++
		n.role = candidate
		n.leaderID = 0
		n.votedFor = n.id
		n.votes = map[int]bool{n.id: true}
		n.resetTimer()
		n.checkMajority()
		last := n.lastEntry()
		path = "/raft/vote"
		request = voteRequest{Term: n.term, CandidateID: n.id, LastLogTerm: last.Term, LastLogIndex: last.Index}
	}
	for id, address := range n.peers {
		if !n.active[id] {
			n.active[id] = true
			go n.sendElectionRPC(ctx, id, address+path, request, n.role, n.term)
		}
	}
}

// One election RPC per peer at a time, with no node lock held during I/O.
func (n *Node) sendElectionRPC(ctx context.Context, peer int, url string, request any, role string, term uint64) {
	n.mu.Lock()
	if n.role != role || n.term != term {
		delete(n.active, peer)
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	response, err := n.call(ctx, url, request, rpcTimeout)
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.active, peer)
	if err != nil {
		return
	}
	n.observeTerm(response.Term)
	if role == candidate && n.role == candidate && n.term == term && response.Term == term && response.Success {
		n.votes[peer] = true
		n.checkMajority()
	}
}
