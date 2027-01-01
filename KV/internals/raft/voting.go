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

func (n *Node) requestVote(req voteRequest) rpcResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.peers[req.CandidateID]; !ok {
		return rpcResponse{Term: n.term}
	}
	if !n.observeTerm(req.Term) {
		return rpcResponse{Term: n.term}
	}
	last := n.lastEntry()
	fresh := req.LastLogTerm > last.Term ||
		(req.LastLogTerm == last.Term && req.LastLogIndex >= last.Index)
	granted := req.Term == n.term && fresh && (n.votedFor == 0 || n.votedFor == req.CandidateID)
	if granted {
		if !n.setHardState(n.term, req.CandidateID) {
			return rpcResponse{Term: n.term}
		}
		n.resetTimer()
	}
	return rpcResponse{Term: n.term, Success: granted}
}

func (n *Node) checkMajority() {
	if n.role == candidate && len(n.votes) > (len(n.peers)+1)/2 {
		n.role = leader
		n.setLeaderIDLocked(n.id)
		n.metrics.electionsWon.Inc()
		nextIndex := n.lastEntry().Index + 1
		n.progress = make(map[int]replicationProgress, len(n.peers))
		for id := range n.peers {
			n.progress[id] = replicationProgress{nextIndex: nextIndex}
		}
		n.updateMetricsLocked()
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

func (n *Node) tick(ctx context.Context) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role == leader {
		for id := range n.peers {
			if !n.active[id] {
				n.active[id] = true
				go n.sendAppend(ctx, id, n.term)
			}
		}
		return
	}
	if n.walErr != nil || time.Now().Before(n.deadline) {
		return
	}
	if !n.setHardState(n.term+1, n.id) {
		return
	}
	n.role = candidate
	n.setLeaderIDLocked(0)
	n.metrics.electionsStarted.Inc()
	n.votes = map[int]bool{n.id: true}
	n.resetTimer()
	n.checkMajority()
	last := n.lastEntry()
	request := voteRequest{Term: n.term, CandidateID: n.id, LastLogTerm: last.Term, LastLogIndex: last.Index}
	for id, address := range n.peers {
		if !n.active[id] {
			n.active[id] = true
			go n.sendVoteRequest(ctx, id, address, request)
		}
	}
}

// One election RPC per peer at a time, with no node lock held during I/O.
func (n *Node) sendVoteRequest(ctx context.Context, peer int, address string, request voteRequest) {
	n.mu.Lock()
	if n.role != candidate || n.term != request.Term {
		delete(n.active, peer)
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	started := time.Now()
	response, err := n.call(ctx, address+"/raft/vote", request, rpcTimeout)
	observeRPC(n.metrics, peer, "vote", started, err != nil)
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.active, peer)
	if err != nil {
		return
	}
	if n.observeTerm(response.Term) && n.role == candidate && n.term == request.Term && response.Term == request.Term && response.Success {
		n.votes[peer] = true
		n.checkMajority()
	}
}
