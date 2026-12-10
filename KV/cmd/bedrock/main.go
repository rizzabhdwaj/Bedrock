package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/rishabh1244/bedrock/internals/raft"
)

func main() {
	port := flag.Int("port", 8080, "local HTTP port")
	peers := flag.String("peers", "", "comma-separated cluster ports (self is optional)")
	walPath := flag.String("wal", "", "WAL path (default: node-<port>.wal)")
	flag.Parse()
	if *port < 1 || *port > 65535 {
		log.Fatal("port must be between 1 and 65535")
	}

	if *walPath == "" {
		*walPath = fmt.Sprintf("node-%d.wal", *port)
	}
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(*port))
	listener, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatal(err)
	}
	node, err := raft.NewWithWAL(*port, *peers, *walPath)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{
		Handler:           newHandler(node),
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go node.Run(context.Background())
	log.Printf("Bedrock listening on http://%s", address)
	log.Fatal(server.Serve(listener))
}

func newHandler(node *raft.Node) http.Handler {
	mux := http.NewServeMux()
	node.RegisterRPC(mux)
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
	return mux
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
