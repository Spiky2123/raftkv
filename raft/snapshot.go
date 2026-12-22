package raft

func (r *Raft) Snapshot(index int, state []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if index <= r.log.lastIncludedIndex {
		return
	}
	term := r.log.TermAt(index)
	r.log.compact(index, term)
	r.snapshot = state
	r.persistWithSnapshotLocked()
}
