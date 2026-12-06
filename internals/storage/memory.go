package memory

type KV_Store struct {
	content map[string][]byte
}

func new_kv() *KV_Store {
	return &KV_Store{content: make(map[string][]byte)}
}

func append_value(store *KV_Store, key string, value []byte) {
	store.content[key] = value
}
