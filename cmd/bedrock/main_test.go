package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rishabh1244/bedrock/internals/storage"
)

func TestKVHTTP(t *testing.T) {
	handler := newHandler(memory.New())

	get := func() map[string][]byte {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/kv", nil))
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("GET /kv: status %d, headers %v", response.Code, response.Header())
		}
		var values map[string][]byte
		if err := json.Unmarshal(response.Body.Bytes(), &values); err != nil || values == nil {
			t.Fatalf("GET /kv: expected a JSON object, got %q (error: %v)", response.Body, err)
		}
		return values
	}
	put := func(value []byte, wantStatus int) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/kv/example", bytes.NewReader(value)))
		if response.Code != wantStatus {
			t.Fatalf("PUT /kv/example: got status %d, want %d", response.Code, wantStatus)
		}
	}

	if values := get(); len(values) != 0 {
		t.Fatalf("expected empty initial store, got %v", values)
	}

	put([]byte("first"), http.StatusNoContent)
	if values := get(); len(values) != 1 || string(values["example"]) != "first" {
		t.Fatalf("expected one stored value, got %v", values)
	}

	binaryValue := []byte{0x00, 0xff}
	put(binaryValue, http.StatusNoContent)
	put(make([]byte, maxValueSize+1), http.StatusRequestEntityTooLarge)
	if values := get(); len(values) != 1 || !bytes.Equal(values["example"], binaryValue) {
		t.Fatalf("expected the replacement binary value to survive a rejected PUT, got %v", values)
	}
}
