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

func (r *Raft) InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	reply := InstallSnapshotReply{Term: r.currentTerm}
	if r.dead {
		return reply
	}

	if args.Term < r.currentTerm {
		return reply
	}

	if args.Term > r.currentTerm {
		r.becomeFollowerLocked(args.Term)
		reply.Term = r.currentTerm
	}

	if r.state == candidate {
		r.state = follower
	}
	r.resetElectionTimerLocked()

	if args.LastIncludedIndex <= r.log.lastIncludedIndex {
		return reply
	}

	r.log.compact(args.LastIncludedIndex, args.LastIncludedTerm)
	r.snapshot = args.Data
	if r.commitIndex < args.LastIncludedIndex {
		r.commitIndex = args.LastIncludedIndex
	}
	if r.lastApplied < args.LastIncludedIndex {
		r.lastApplied = args.LastIncludedIndex
	}
	r.persistWithSnapshotLocked()

	r.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotIndex: args.LastIncludedIndex,
		SnapshotTerm:  args.LastIncludedTerm,
	}
	return reply
}
