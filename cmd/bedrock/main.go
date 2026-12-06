package main

import (
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/rishabh1244/bedrock/internals/storage"
)

const maxValueSize = 1 << 20 // 1 MiB

func main() {
	port := flag.Int("port", 8080, "local HTTP port")
	flag.Parse()
	if *port < 1 || *port > 65535 {
		log.Fatal("port must be between 1 and 65535")
	}

	server := &http.Server{
		Addr:              net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)),
		Handler:           newHandler(memory.New()),
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Bedrock listening on http://%s", server.Addr)
	log.Fatal(server.ListenAndServe())
}

func newHandler(store *memory.KV_Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(store.Snapshot()); err != nil {
			log.Printf("writing store snapshot: %v", err)
		}
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueSize))
		if err != nil {
			var limitErr *http.MaxBytesError
			if errors.As(err, &limitErr) {
				http.Error(w, "value exceeds 1 MiB", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "could not read value", http.StatusBadRequest)
			}
			return
		}
	store.Put(r.PathValue("key"), value)
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}
