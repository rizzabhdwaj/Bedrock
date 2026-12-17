package raft

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type walMetadata struct {
	Term        uint64   `json:"term"`
	VotedFor    int      `json:"voted_for"`
	Terms       []uint64 `json:"entry_terms"`
	CommitIndex uint64   `json:"commit_index"`
}

type wal struct {
	path string
	meta walMetadata
	ends []int64 // Byte offset after each complete command.
}

func openWAL(path string) (*wal, []Entry, error) {
	w := &wal{path: path}
	data, err := os.ReadFile(path + ".meta")
	flags := os.O_RDWR
	if errors.Is(err, os.ErrNotExist) {
		flags |= os.O_CREATE
	} else if err != nil {
		return nil, nil, err
	} else if err := json.Unmarshal(data, &w.meta); err != nil {
		return nil, nil, fmt.Errorf("invalid metadata: %w", err)
	}
	f, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	var entries []Entry
	var offset int64
	reader := bufio.NewReader(f)
	for {
		line, err := reader.ReadString('\n')
		if err == io.EOF {
			// A crash during append can leave an unfinished final line.
			if line != "" {
				if err := truncateWAL(f, offset); err != nil {
					return nil, nil, err
				}
			}
			break
		}
		if err != nil {
			return nil, nil, err
		}
		i := len(entries)
		command, err := parseWALLine(strings.TrimSuffix(line, "\n"))
		if err != nil || i >= len(w.meta.Terms) || w.meta.Terms[i] == 0 || w.meta.Terms[i] > w.meta.Term {
			return nil, nil, fmt.Errorf("invalid WAL record or missing term at line %d", i+1)
		}
		entry := Entry{Index: uint64(i + 1), Term: w.meta.Terms[i], Command: command}
		entry.digest = entryDigest(entry)
		entries = append(entries, entry)
		offset += int64(len(line))
		w.ends = append(w.ends, offset)
	}
	// Metadata is written before commands, so any surplus terms are unused.
	if w.meta.CommitIndex > uint64(len(entries)) {
		return nil, nil, errors.New("WAL is missing committed entries")
	}
	w.meta.Terms = w.meta.Terms[:len(entries)]
	return w, entries, nil
}

// Keep the WAL readable. Escape bytes that would break the line format and
// spaces in keys; ordinary values (including spaces) stay as plain text.
func walLine(command Command) string {
	key := strings.ReplaceAll(escapeWAL(command.Key), " ", `\x20`)
	if command.Delete {
		return "DELETE " + key + "\n"
	}
	return "PUT " + key + " " + escapeWAL(string(command.Value)) + "\n"
}

func escapeWAL(value string) string {
	quoted := strconv.Quote(value)
	return quoted[1 : len(quoted)-1]
}

func parseWALLine(line string) (Command, error) {
	op, rest, _ := strings.Cut(line, " ")
	key, value, hasValue := strings.Cut(rest, " ")
	if (op != "PUT" || !hasValue) && (op != "DELETE" || hasValue) {
		return Command{}, errors.New("expected PUT key value or DELETE key")
	}
	key, err := strconv.Unquote(`"` + key + `"`)
	if err != nil {
		return Command{}, err
	}
	value, err = strconv.Unquote(`"` + value + `"`)
	command := Command{Key: key, Value: []byte(value), Delete: op == "DELETE"}
	if err != nil || !validCommand(command) {
		return Command{}, errors.New("invalid WAL command")
	}
	return command, nil
}

// Drop a conflicting suffix before changing its metadata. This ensures that
// after an interruption the commands on disk always have the right terms.
func (w *wal) writeEntry(entry Entry) error {
	f, err := os.OpenFile(w.path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	prefix := int(entry.Index - 1)
	var offset int64
	if prefix > 0 {
		offset = w.ends[prefix-1]
	}
	if prefix < len(w.ends) {
		if err := truncateWAL(f, offset); err != nil {
			return err
		}
	}
	meta := w.meta
	meta.Terms = append(meta.Terms[:prefix], entry.Term)
	if err := w.saveMetadata(meta); err != nil {
		return err
	}
	line := walLine(entry.Command)
	if _, err := f.WriteString(line); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	w.ends = append(w.ends[:prefix], offset+int64(len(line)))
	return nil
}

func truncateWAL(f *os.File, offset int64) error {
	if err := f.Truncate(offset); err != nil {
		return err
	}
	return f.Sync()
}

func (w *wal) saveMetadata(meta walMetadata) error {
	dir := filepath.Dir(w.path)
	f, err := os.CreateTemp(dir, ".raft-meta-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := json.NewEncoder(f).Encode(meta); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), w.path+".meta"); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return err
	}
	w.meta = meta
	return nil
}
