package raft

type Storage interface {
	SaveState(state []byte)
	SaveStateAndSnapshot(state, snapshot []byte)
	LoadState() []byte
	LoadSnapshot() []byte
}
