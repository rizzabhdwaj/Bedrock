package memory

import (
	"bytes"
	"sync"
)

type KV_Store struct {
	mu      sync.RWMutex
	content map[string][]byte
}

func New() *KV_Store {
	return &KV_Store{content: make(map[string][]byte)}
}

// Put inserts or replaces the value for key.
func (store *KV_Store) Put(key string, value []byte) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.content[key] = bytes.Clone(value)
}

func (store *KV_Store) Delete(key string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	delete(store.content, key)
}

// Snapshot returns a copy of the store that callers can read or modify independently.
func (store *KV_Store) Snapshot() map[string][]byte {
	store.mu.RLock()
	defer store.mu.RUnlock()
	result := make(map[string][]byte, len(store.content))
	for key, value := range store.content {
		result[key] = bytes.Clone(value)
	}
	return result
}
