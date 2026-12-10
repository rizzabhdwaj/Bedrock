package raft

import "context"

type appendRequest struct {
	Term      uint64 `json:"term"`
	LeaderID  int    `json:"leader_id"`
	PrevIndex uint64 `json:"prev_index"`
	PrevTerm  uint64 `json:"prev_term"`
	Entry     *Entry `json:"entry,omitempty"` // An empty request serves as a heartbeat.
}

func (n *Node) sendAppend(ctx context.Context, peer int, term uint64) {
	n.replicate(ctx, peer, term)
	n.mu.Lock()
	delete(n.active, peer)
	n.mu.Unlock()
}

func (n *Node) replicate(ctx context.Context, peer int, term uint64) {
	lock := n.peerMu[peer]
	lock.Lock()
	defer lock.Unlock()

	n.mu.Lock()
	if n.role != leader || n.term != term {
		n.mu.Unlock()
		return
	}
	progress := n.progress[peer]
	req := appendRequest{Term: term, LeaderID: n.id, PrevIndex: progress.nextIndex - 1}
	if req.PrevIndex > 0 {
		req.PrevTerm = n.log[req.PrevIndex-1].Term
	}
	if progress.nextIndex <= uint64(len(n.log)) {
		entry := n.log[progress.nextIndex-1]
		req.Entry = &entry
	}
	n.mu.Unlock()

	response, err := n.call(ctx, n.peers[peer]+"/raft/apply", req, rpcTimeout)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.observeTerm(response.Term) || n.role != leader || n.term != term || response.Term != term {
		return
	}
	if response.Success {
		progress.matchIndex = req.PrevIndex
		if req.Entry != nil {
			progress.matchIndex = req.Entry.Index
		}
		progress.nextIndex = progress.matchIndex + 1
	} else if response.NextIndex > 0 && response.NextIndex < progress.nextIndex {
		progress.nextIndex = response.NextIndex
		// A restarted peer may have lost a previously acknowledged prefix.
		if req.PrevIndex <= progress.matchIndex {
			progress.matchIndex = 0
		}
	}
	n.progress[peer] = progress
}

func (n *Node) apply(req appendRequest) rpcResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.observeTerm(req.Term) || req.Term < n.term {
		return rpcResponse{Term: n.term}
	}
	n.role = follower
	n.leaderID = req.LeaderID
	n.votes = nil
	n.progress = nil
	n.resetTimer()

	if req.PrevIndex > uint64(len(n.log)) {
		return rpcResponse{Term: n.term, NextIndex: uint64(len(n.log)) + 1}
	}
	if req.PrevIndex > 0 && n.log[req.PrevIndex-1].Term != req.PrevTerm {
		return rpcResponse{Term: n.term, NextIndex: req.PrevIndex}
	}
	if entry := req.Entry; entry != nil {
		if entry.Index <= uint64(len(n.log)) && sameEntry(n.log[entry.Index-1], *entry) {
			return rpcResponse{Term: n.term, Success: true}
		}
		if !n.writeEntry(*entry) {
			return rpcResponse{Term: n.term}
		}
	}
	return rpcResponse{Term: n.term, Success: true}
}
