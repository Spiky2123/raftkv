package raft

import (
	"bytes"
	"math/rand"
	"raftkv/storage"
	"testing"
	"time"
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

func TestInstallSnapshotOnFollower(t *testing.T) {
	store := storage.NewMemory()
	r := New(1, []int{0, 1, 2}, nil, store, rand.New(rand.NewSource(2)))
	r.Start()
	defer r.Kill()

	r.mu.Lock()
	r.currentTerm = 1
	r.log.Append(LogEntry{Term: 1, Command: 1})
	r.log.Append(LogEntry{Term: 1, Command: 2})
	r.mu.Unlock()

	data := []byte{1, 2, 3, 4}
	args := InstallSnapshotArgs{
		Term:              2,
		LeaderID:          0,
		LastIncludedIndex: 5,
		LastIncludedTerm:  2,
		Data:              data,
	}
	reply := r.Handle("InstallSnapshot", args).(InstallSnapshotReply)

	if reply.Term != 2 {
		t.Fatalf("reply.Term = %d, want 2", reply.Term)
	}

	select {
	case msg := <-r.ApplyCh():
		if !msg.SnapshotValid {
			t.Fatalf("expected a snapshot ApplyMsg, got %+v", msg)
		}
		if msg.SnapshotIndex != 5 || msg.SnapshotTerm != 2 {
			t.Fatalf("snapshot msg index=%d term=%d, want 5/2", msg.SnapshotIndex, msg.SnapshotTerm)
		}
		if !bytes.Equal(msg.Snapshot, data) {
			t.Fatalf("snapshot msg data=%v, want %v", msg.Snapshot, data)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("no snapshot ApplyMsg delivered within 1s")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.log.lastIncludedIndex != 5 || r.log.lastIncludedTerm != 2 {
		t.Fatalf("log offset = %d/%d, want 5/2", r.log.lastIncludedIndex, r.log.lastIncludedTerm)
	}
	if r.log.LastIndex() != 5 {
		t.Fatalf("LastIndex = %d, want 5 (whole log discarded)", r.log.LastIndex())
	}
	if r.commitIndex != 5 || r.lastApplied != 5 {
		t.Fatalf("commitIndex=%d lastApplied=%d, want both 5", r.commitIndex, r.lastApplied)
	}
	if !bytes.Equal(r.snapshot, data) {
		t.Fatalf("stored snapshot=%v, want %v", r.snapshot, data)
	}
	if r.currentTerm != 2 {
		t.Fatalf("currentTerm=%d, want 2", r.currentTerm)
	}
}

func TestLeaderSendsInstallSnapshot(t *testing.T) {
	c := makeCluster(t, 3)
	c.start()
	leader := c.checkOneLeader(t)

	follower := (leader + 1) % 3
	c.disconnect(follower)

	for i := 0; i < 5; i++ {
		c.one(t, 100+i, 2)
	}
	for i := 0; i < 3; i++ {
		if c.connected[i] {
			c.nodes[i].Snapshot(5, []byte{byte(i), 9, 9})
		}
	}

	c.one(t, 200, 2)
	c.one(t, 201, 2)

	c.reconnect(follower)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := c.nCommitted(7); n >= 3 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("follower %d never caught up via InstallSnapshot", follower)
}
