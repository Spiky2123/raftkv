package storage

import "sync"

type Memory struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func NewMemory() *Memory {
	mem := Memory{state: make([]byte, 0)}
	return &mem
}

func (m *Memory) SaveState(state []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = make([]byte, len(state))
	copy(m.state, state)
}

func (m *Memory) SaveStateAndSnapshot(state, snapshot []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = make([]byte, len(state))
	copy(m.state, state)
	m.snapshot = make([]byte, len(snapshot))
	copy(m.snapshot, snapshot)
}

func (m *Memory) LoadState() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(m.state))
	copy(cp, m.state)
	return cp
}

func (m *Memory) LoadSnapshot() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(m.snapshot))
	copy(cp, m.snapshot)
	return cp
}
