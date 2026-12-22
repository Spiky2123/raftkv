package storage

import (
	"bytes"
	"testing"
)

func TestMemoryStateRoundTrip(t *testing.T) {
	s := NewMemory()

	if len(s.LoadState()) != 0 {
		t.Fatal("expected new memory to have empty state")
	}

	value := []byte{21, 213, 12, 3, 4}
	s.SaveState(value)
	got := s.LoadState()
	if !bytes.Equal(got, value) {
		t.Fatalf("expected %v, got %v instead", value, got)
	}

	value = []byte{6, 7, 8, 9, 6, 7, 10}
	s.SaveState(value)
	got = s.LoadState()
	if !bytes.Equal(got, value) {
		t.Fatalf("expected %v, got %v instead", value, got)
	}
}

func TestMemorySnapshotRoundTrip(t *testing.T) {
	s := NewMemory()

	if len(s.LoadSnapshot()) != 0 {
		t.Fatal("expected new memory to have empty snapshot")
	}

	state := []byte{1, 2, 3}
	snap := []byte{9, 8, 7, 6}
	s.SaveStateAndSnapshot(state, snap)

	if got := s.LoadState(); !bytes.Equal(got, state) {
		t.Fatalf("expected state %v, got %v", state, got)
	}
	if got := s.LoadSnapshot(); !bytes.Equal(got, snap) {
		t.Fatalf("expected snapshot %v, got %v", snap, got)
	}

	newState := []byte{4, 5}
	s.SaveState(newState)
	if got := s.LoadState(); !bytes.Equal(got, newState) {
		t.Fatalf("expected state %v, got %v", newState, got)
	}
	if got := s.LoadSnapshot(); !bytes.Equal(got, snap) {
		t.Fatalf("expected snapshot to survive SaveState, got %v", got)
	}
}
