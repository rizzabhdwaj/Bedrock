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

	// As in the Rust version, writes apply locally before best-effort broadcast.
	replica := commandRequest{Term: term, NodeID: n.id, Command: req.Command}
	responses := make(chan rpcResponse, len(n.peers))
	for _, address := range n.peers {
		go func(address string) {
			response, err := n.call(context.Background(), address+"/raft/apply", replica, rpcTimeout)
			if err != nil {
				response = rpcResponse{}
			}
			responses <- response
		}(address)
	}
	for range n.peers {
		response := <-responses
		n.mu.Lock()
		n.observeTerm(response.Term)
		n.mu.Unlock()
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	return rpcResponse{Term: n.term, Success: n.term == term && n.role == leader}
}

func (n *Node) apply(req commandRequest) rpcResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.observeTerm(req.Term)
	if req.Term < n.term {
		return rpcResponse{Term: n.term}
	}
	n.appendCommand(req.Command, req.Term)
	return rpcResponse{Term: n.term, Success: true}
}
