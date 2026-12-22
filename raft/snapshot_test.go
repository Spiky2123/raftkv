package raft

import (
	"bytes"
	"math/rand"
	"raftkv/storage"
	"testing"
)

func TestSnapshotTruncatesAndPersists(t *testing.T) {
	store := storage.NewMemory()
	r := New(0, []int{0, 1, 2}, nil, store, rand.New(rand.NewSource(1)))

	// Build a committed log: indices 1..5.
	r.mu.Lock()
	r.currentTerm = 1
	for i := 1; i <= 5; i++ {
		r.log.Append(LogEntry{Term: 1, Command: i})
	}
	r.commitIndex = 5
	r.lastApplied = 5
	r.mu.Unlock()

	snapBytes := []byte{42, 7, 99}
	r.Snapshot(3, snapBytes)

	r.mu.Lock()
	if r.log.TermAt(2) != -1 {
		t.Fatalf("expected index 2 discarded, TermAt=%d", r.log.TermAt(2))
	}
	if r.log.TermAt(3) != 1 {
		t.Fatalf("expected snapshot point index 3 term 1, got %d", r.log.TermAt(3))
	}
	if r.log.TermAt(4) != 1 || r.log.TermAt(5) != 1 {
		t.Fatalf("expected indices 4,5 to survive")
	}
	if r.log.LastIndex() != 5 {
		t.Fatalf("expected last index 5, got %d", r.log.LastIndex())
	}
	if r.log.lastIncludedIndex != 3 {
		t.Fatalf("expected lastIncludedIndex 3, got %d", r.log.lastIncludedIndex)
	}
	r.mu.Unlock()

	r2 := New(0, []int{0, 1, 2}, nil, store, rand.New(rand.NewSource(1)))
	r2.mu.Lock()
	defer r2.mu.Unlock()
	if !bytes.Equal(r2.snapshot, snapBytes) {
		t.Fatalf("snapshot not restored: got %v want %v", r2.snapshot, snapBytes)
	}
	if r2.log.lastIncludedIndex != 3 {
		t.Fatalf("restored lastIncludedIndex=%d, want 3", r2.log.lastIncludedIndex)
	}

	if r2.lastApplied != 3 || r2.commitIndex != 3 {
		t.Fatalf("restored lastApplied=%d commitIndex=%d, want both 3",
			r2.lastApplied, r2.commitIndex)
	}
	if r2.log.LastIndex() != 5 {
		t.Fatalf("restored last index=%d, want 5", r2.log.LastIndex())
	}
}
