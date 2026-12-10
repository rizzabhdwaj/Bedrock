package raft

import (
	"bytes"
	"context"
	"errors"
	"time"

	memory "github.com/rishabh1244/bedrock/internals/storage"
)

const MaxValueSize = 1 << 20 // 1 MiB

var (
	ErrNoLeader       = errors.New("leader is unavailable")
	ErrForward        = errors.New("leader did not accept the write")
	ErrWAL            = errors.New("write-ahead log is unavailable")
	ErrInvalidCommand = errors.New("invalid Raft command")
)

type Command struct {
	Key    string `json:"key"`
	Value  []byte `json:"value"`
	Delete bool   `json:"delete,omitempty"`
}

type Entry struct {
	Index   uint64  `json:"index"`
	Term    uint64  `json:"term"`
	Command Command `json:"command"`
	digest  [32]byte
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

func (n *Node) applyCommand(command Command) {
	if command.Delete {
		n.store.Delete(command.Key)
	} else {
		n.store.Put(command.Key, command.Value)
	}
}

// The caller holds n.mu. Persist before changing the log or store in memory.
func (n *Node) writeEntry(entry Entry) bool {
	if n.wal != nil {
		if err := n.wal.writeEntry(entry); err != nil {
			n.failWAL(err)
			return false
		}
	}
	prefix := entry.Index - 1
	if prefix < uint64(len(n.log)) {
		clear(n.log[prefix:])
		n.log = n.log[:prefix]
		n.store = memory.New()
		for _, retained := range n.log {
			n.applyCommand(retained.Command)
		}
	}
	entry.Command.Value = append([]byte{}, entry.Command.Value...)
	entry.digest = entryDigest(entry)
	n.log = append(n.log, entry)
	n.applyCommand(entry.Command)
	return true
}

func sameEntry(a, b Entry) bool {
	return a.Term == b.Term && a.Command.Key == b.Command.Key &&
		a.Command.Delete == b.Command.Delete && bytes.Equal(a.Command.Value, b.Command.Value)
}

func (n *Node) Delete(ctx context.Context, key string) error {
	return n.Put(ctx, Command{Key: key, Delete: true})
}

func (n *Node) Put(ctx context.Context, command Command) error {
	if !validCommand(command) {
		return ErrInvalidCommand
	}
	info := n.Info()
	request := commandRequest{Term: info.Term, NodeID: n.id, Command: command}
	if info.Role == leader {
		response := n.propose(request)
		if response.WALFailed {
			return ErrWAL
		}
		if !response.Success {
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
	ok = n.observeTerm(response.Term)
	n.mu.Unlock()
	if !ok || response.WALFailed {
		return ErrWAL
	}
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
	if !n.observeTerm(req.Term) {
		term := n.term
		n.mu.Unlock()
		return rpcResponse{Term: term, WALFailed: true}
	}
	term := n.term
	if n.role != leader {
		n.mu.Unlock()
		return rpcResponse{Term: term}
	}
	if !n.writeEntry(Entry{Index: uint64(len(n.log)) + 1, Term: term, Command: req.Command}) {
		n.mu.Unlock()
		return rpcResponse{Term: term, WALFailed: true}
	}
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
	return rpcResponse{Term: n.term, Success: n.term == term && n.role == leader, WALFailed: n.walErr != nil}
}
