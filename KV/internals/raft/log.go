package raft

import (
	"context"
	"errors"
	"time"
)

const MaxValueSize = 1 << 20 // 1 MiB

var (
	ErrNoLeader = errors.New("leader is unavailable")
	ErrForward  = errors.New("leader did not accept the write")
)

type Command struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type Entry struct {
	Index   uint64  `json:"index"`
	Term    uint64  `json:"term"`
	Command Command `json:"command"`
}

type commandRequest struct {
	Term    uint64  `json:"term"`
	NodeID  int     `json:"node_id"`
	Command Command `json:"command"`
}

func (n *Node) Log() []Entry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.copyLog()
}

// The caller holds n.mu.
func (n *Node) copyLog() []Entry {
	entries := make([]Entry, len(n.log))
	for i, entry := range n.log {
		entries[i] = entry
		entries[i].Command.Value = append([]byte{}, entry.Command.Value...)
	}
	return entries
}

func (n *Node) lastEntry() Entry {
	if len(n.log) == 0 {
		return Entry{}
	}
	return n.log[len(n.log)-1]
}

func (n *Node) appendCommand(command Command, term uint64) {
	command.Value = append([]byte{}, command.Value...)
	n.store.Put(command.Key, command.Value)
	n.log = append(n.log, Entry{Index: uint64(len(n.log)) + 1, Term: term, Command: command})
}

func (n *Node) Put(ctx context.Context, command Command) error {
	info := n.Info()
	request := commandRequest{Term: info.Term, NodeID: n.id, Command: command}
	if info.Role == leader {
		if !n.propose(request).Success {
			return ErrNoLeader
		}
		return nil
	}
	address, ok := n.peers[info.LeaderID]
	if !ok {
		return ErrNoLeader
	}
	response, err := n.call(ctx, address+"/raft/propose", request, 500*time.Millisecond)
	if err != nil {
		return ErrForward
	}
	n.mu.Lock()
	n.observeTerm(response.Term)
	n.mu.Unlock()
	if !response.Success {
		return ErrForward
	}
	return nil
}

// this is the leader’s write path. It applies a command locally, sends it to the other nodes, then checks whether it’s still the leader.
func (n *Node) propose(req commandRequest) rpcResponse {
	n.writeMu.Lock()
	defer n.writeMu.Unlock()

	n.mu.Lock()
	n.observeTerm(req.Term)
	term := n.term
	if n.role != leader {
		n.mu.Unlock()
		return rpcResponse{Term: term}
	}
	n.appendCommand(req.Command, term)
	n.mu.Unlock()

	// Try each peer once before returning. The leader loop retries lagging peers.
	done := make(chan struct{}, len(n.peers))
	for id := range n.peers {
		go func() {
			n.replicate(context.Background(), id, term)
			done <- struct{}{}
		}()
	}
	for range n.peers {
		<-done
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	return rpcResponse{Term: n.term, Success: n.term == term && n.role == leader}
}
