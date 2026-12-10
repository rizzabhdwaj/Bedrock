package raft

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestLogPage(t *testing.T) {
	n, err := New(8080, "")
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("a", 95) + "日"
	for i := uint64(1); i <= 1000; i++ {
		n.writeEntry(Entry{Index: i, Term: 1, Command: Command{Key: key}})
	}
	n.writeEntry(Entry{Index: 1000, Term: 1, Command: Command{Key: key, Delete: true}})

	latest := n.LogPage(0)
	if latest.LastIndex != 1000 || len(latest.Entries) != 12 || latest.Entries[0].Index != 989 || latest.Entries[11].Index != 1000 {
		t.Fatalf("unexpected latest page: %+v", latest)
	}
	last := latest.Entries[11]
	if last.Op != "DELETE" || last.Digest == latest.Entries[10].Digest || !utf8.ValidString(last.Key) || !strings.HasSuffix(last.Key, "…") {
		t.Fatalf("unexpected DELETE summary: %+v", last)
	}
	older := n.LogPage(latest.Entries[0].Index)
	if older.LastIndex != 1000 || len(older.Entries) != 12 || older.Entries[0].Index != 977 || older.Entries[11].Index != 988 {
		t.Fatalf("unexpected previous page: %+v", older)
	}
	if page := n.LogPage(1); page.LastIndex != 1000 || len(page.Entries) != 0 {
		t.Fatalf("unexpected page before first entry: %+v", page)
	}
}
