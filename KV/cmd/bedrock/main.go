package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/rishabh1244/bedrock/internals/raft"
	"github.com/rishabh1244/bedrock/internals/server"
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
	node, err := raft.New(*port, *peers, *walPath)
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	node.RegisterRPC(mux)
	node.RegisterMetrics(mux)
	server.RegisterRoutes(mux, node)
	httpServer := &http.Server{
		Handler:           mux,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go node.Run(context.Background())
	log.Printf("Bedrock listening on http://%s", address)
	log.Fatal(httpServer.Serve(listener))
}
