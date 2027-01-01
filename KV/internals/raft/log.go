package raft

import (
	"bytes"
	"context"
	"errors"
	"time"
)

const MaxValueSize = 1 << 20 // 1 MiB
const commitTimeout = 750 * time.Millisecond

var (
	ErrNoLeader       = errors.New("leader is unavailable")
	ErrForward        = errors.New("leader did not accept the write")
	ErrWAL            = errors.New("write-ahead log is unavailable")
	ErrInvalidCommand = errors.New("invalid Raft command")
	ErrCommitTimeout  = errors.New("write did not reach a majority before the deadline; it may still commit")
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

// The caller holds n.mu. Appending does not apply the command.
func (n *Node) writeEntry(entry Entry) bool {
	if err := n.wal.writeEntry(entry); err != nil {
		n.failWAL(err)
		return false
	}
	prefix := entry.Index - 1
	if prefix < uint64(len(n.log)) {
		clear(n.log[prefix:])
		n.log = n.log[:prefix]
	}
	entry.Command.Value = append([]byte{}, entry.Command.Value...)
	entry.digest = entryDigest(entry)
	n.log = append(n.log, entry)
	n.updateMetricsLocked()
	return true
}

// The caller holds n.mu. Persist the commit index before applying commands so
// a restart can rebuild the store from the same committed prefix.
func (n *Node) commitTo(index uint64) bool {
	if index <= n.commitIndex {
		return true
	}
	meta := n.wal.meta
	meta.CommitIndex = index
	if err := n.wal.saveMetadata(meta); err != nil {
		n.failWAL(err)
		return false
	}
	for _, entry := range n.log[n.commitIndex:index] {
		n.applyCommand(entry.Command)
	}
	n.commitIndex = index
	n.updateMetricsLocked()
	return true
}

func sameEntry(a, b Entry) bool {
	return a.Term == b.Term && a.Command.Key == b.Command.Key &&
		a.Command.Delete == b.Command.Delete && bytes.Equal(a.Command.Value, b.Command.Value)
}

func (n *Node) Delete(ctx context.Context, key string) error {
	return n.Put(ctx, Command{Key: key, Delete: true})
}

func (n *Node) Put(ctx context.Context, command Command) (result error) {
	started := time.Now()
	n.metrics.proposalsInFlight.Inc()
	defer func() {
		n.metrics.proposalsInFlight.Dec()
		n.metrics.proposalDuration.Observe(time.Since(started).Seconds())
		label := "success"
		switch {
		case errors.Is(result, ErrInvalidCommand):
			label = "invalid"
		case errors.Is(result, ErrCommitTimeout):
			label = "commit_timeout"
		case errors.Is(result, ErrNoLeader):
			label = "no_leader"
		case errors.Is(result, ErrForward):
			label = "forward_error"
		case errors.Is(result, ErrWAL):
			label = "wal_error"
		}
		n.metrics.proposals.WithLabelValues(label).Inc()
	}()
	if !validCommand(command) {
		return ErrInvalidCommand
	}
	info := n.Info()
	request := commandRequest{Term: info.Term, NodeID: n.id, Command: command}
	if info.Role == leader {
		response := n.propose(ctx, request)
		if response.WALFailed {
			return ErrWAL
		}
		if response.CommitTimeout {
			return ErrCommitTimeout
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
	callStarted := time.Now()
	response, err := n.call(ctx, address+"/raft/propose", request, 2*commitTimeout)
	observeRPC(n.metrics, info.LeaderID, "propose", callStarted, err != nil)
	if err != nil {
		return ErrForward
	}
	n.mu.Lock()
	ok = n.observeTerm(response.Term)
	n.mu.Unlock()
	if !ok || response.WALFailed {
		return ErrWAL
	}
	if response.CommitTimeout {
		return ErrCommitTimeout
	}
	if !response.Success {
		return ErrForward
	}
	return nil
}

// Append locally, then wait for the replication loop to commit this entry.
func (n *Node) propose(ctx context.Context, req commandRequest) rpcResponse {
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
	index := uint64(len(n.log)) + 1
	if !n.writeEntry(Entry{Index: index, Term: term, Command: req.Command}) {
		n.mu.Unlock()
		return rpcResponse{Term: term, WALFailed: true}
	}
	n.advanceCommit() // A single-node cluster already has a majority.
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		stillLeader := n.term == term && n.role == leader
		response := rpcResponse{Term: n.term, Success: stillLeader && n.commitIndex >= index, WALFailed: n.walErr != nil}
		n.mu.Unlock()
		if !stillLeader || response.Success {
			return response
		}
		select {
		case <-ctx.Done():
			response.CommitTimeout = true
			return response
		case <-ticker.C:
		}
	}
}
