package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
	"unicode/utf8"
)

type rpcResponse struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	NextIndex     uint64 `json:"next_index,omitempty"` // Retry hint for a rejected append.
	WALFailed     bool   `json:"wal_failed,omitempty"`
	CommitTimeout bool   `json:"commit_timeout,omitempty"`
}

func (n *Node) RegisterRPC(mux *http.ServeMux) {
	mux.HandleFunc("POST /raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var req voteRequest
		if readRPC(w, r, &req) {
			writeRPC(w, n.requestVote(req))
		}
	})
	mux.HandleFunc("POST /raft/propose", func(w http.ResponseWriter, r *http.Request) {
		var req commandRequest
		if n.readCommand(w, r, &req) {
			writeRPC(w, n.propose(r.Context(), req))
		}
	})
	mux.HandleFunc("POST /raft/apply", func(w http.ResponseWriter, r *http.Request) {
		var req appendRequest
		if !readRPC(w, r, &req) {
			return
		}
		if _, ok := n.peers[req.LeaderID]; !ok || req.Term == 0 ||
			(req.Entry != nil && (req.Entry.Index == 0 || req.Entry.Index-1 != req.PrevIndex ||
				req.Entry.Term == 0 || req.Entry.Term > req.Term || !validCommand(req.Entry.Command))) {
			http.Error(w, "invalid Raft append", http.StatusBadRequest)
			return
		}
		writeRPC(w, n.apply(req))
	})
}

func readRPC(w http.ResponseWriter, r *http.Request, req any) bool {
	// JSON may expand keys through escaping and values through base64.
	body := http.MaxBytesReader(w, r.Body, 8*MaxValueSize)
	if err := json.NewDecoder(body).Decode(req); err != nil {
		http.Error(w, "invalid Raft request", http.StatusBadRequest)
		return false
	}
	return true
}

func (n *Node) readCommand(w http.ResponseWriter, r *http.Request, req *commandRequest) bool {
	if !readRPC(w, r, req) {
		return false
	}
	if _, ok := n.peers[req.NodeID]; !ok || !validCommand(req.Command) {
		http.Error(w, "invalid Raft command", http.StatusBadRequest)
		return false
	}
	return true
}

func validCommand(command Command) bool {
	return command.Key != "" && utf8.ValidString(command.Key) && len(command.Value) <= MaxValueSize &&
		(!command.Delete || len(command.Value) == 0)
}

func writeRPC(w http.ResponseWriter, response rpcResponse) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func (n *Node) call(ctx context.Context, url string, request any, timeout time.Duration) (rpcResponse, error) {
	var response rpcResponse
	body, err := json.Marshal(request)
	if err != nil {
		return response, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return response, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := n.client.Do(req)
	if err != nil {
		return response, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return response, fmt.Errorf("Raft RPC returned %s", res.Status)
	}
	err = json.NewDecoder(res.Body).Decode(&response)
	return response, err
}
