package server

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"

	"github.com/rishabh1244/bedrock/internals/raft"
)

// RegisterRoutes adds the client and dashboard HTTP endpoints.
func RegisterRoutes(mux *http.ServeMux, node *raft.Node) {
	mux.HandleFunc("GET /node", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, node.Snapshot())
	})
	mux.HandleFunc("GET /info", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, node.Info())
	})
	mux.HandleFunc("GET /log", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, node.Log())
	})
	mux.HandleFunc("GET /log/page", func(w http.ResponseWriter, r *http.Request) {
		var before uint64
		if query := r.URL.Query(); query.Has("before") {
			var err error
			before, err = strconv.ParseUint(query.Get("before"), 10, 64)
			if err != nil || before == 0 {
				http.Error(w, "before must be a positive log index", http.StatusBadRequest)
				return
			}
		}
		writeJSON(w, node.LogPage(before))
	})
	mux.HandleFunc("GET /kv", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, node.Values())
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, raft.MaxValueSize))
		if err != nil {
			var limitErr *http.MaxBytesError
			if errors.As(err, &limitErr) {
				http.Error(w, "value exceeds 1 MiB", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "could not read value", http.StatusBadRequest)
			}
			return
		}
		command := raft.Command{Key: r.PathValue("key"), Value: value}
		writeResult(w, node.Put(r.Context(), command))
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		writeResult(w, node.Delete(r.Context(), r.PathValue("key")))
	})
}

func writeResult(w http.ResponseWriter, err error) {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	status := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, raft.ErrForward):
		status = http.StatusBadGateway
	case errors.Is(err, raft.ErrInvalidCommand):
		status = http.StatusBadRequest
	}
	http.Error(w, err.Error(), status)
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("writing JSON response: %v", err)
	}
}
