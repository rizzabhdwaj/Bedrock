package raft

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"unicode/utf8"
)

const logPageSize = 12

type LogPage struct {
	LastIndex uint64            `json:"last_index"`
	Entries   []LogEntrySummary `json:"entries"`
}

type LogEntrySummary struct {
	Index  uint64 `json:"index"`
	Term   uint64 `json:"term"`
	Op     string `json:"op"`
	Key    string `json:"key"`
	Digest string `json:"digest"`
}

// LogPage returns the latest page, or the page strictly before an index.
func (n *Node) LogPage(before uint64) LogPage {
	n.mu.Lock()
	defer n.mu.Unlock()
	end := uint64(len(n.log))
	if before > 0 {
		end = min(end, before-1)
	}
	start := end - min(end, logPageSize)
	page := LogPage{LastIndex: uint64(len(n.log)), Entries: make([]LogEntrySummary, 0, end-start)}
	for _, entry := range n.log[start:end] {
		op := "PUT"
		if entry.Command.Delete {
			op = "DELETE"
		}
		key := entry.Command.Key
		if len(key) > 96 {
			cut := 96
			for !utf8.RuneStart(key[cut]) {
				cut--
			}
			key = key[:cut] + "…"
		}
		page.Entries = append(page.Entries, LogEntrySummary{
			Index: entry.Index, Term: entry.Term, Op: op, Key: key, Digest: hex.EncodeToString(entry.digest[:]),
		})
	}
	return page
}

// Hash once when an entry is added or recovered. Polling never reads values.
func entryDigest(entry Entry) [sha256.Size]byte {
	var header [17]byte
	binary.BigEndian.PutUint64(header[:8], entry.Term)
	binary.BigEndian.PutUint64(header[8:16], uint64(len(entry.Command.Key)))
	if entry.Command.Delete {
		header[16] = 1
	}
	hash := sha256.New()
	hash.Write(header[:])
	io.WriteString(hash, entry.Command.Key)
	hash.Write(entry.Command.Value)
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	return digest
}
