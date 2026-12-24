package raft

import (
	"math/rand"
	"sync"
	"time"
)

const noVote = -1

type State int

const (
	follower State = iota
	candidate
	leader
)

type Raft struct {
	mu               sync.Mutex
	id               int
	state            State
	dead             bool
	currentTerm      int
	log              *Log
	snapshot         []byte
	pendingSnapshot  *ApplyMsg
	votedFor         int
	electionDeadline time.Time
	peers            []int
	nextIndex        []int
	matchIndex       []int
	commitIndex      int
	lastApplied      int
	applyCh          chan ApplyMsg
	done             chan struct{}
	transport        Transport
	storage          Storage
	rng              *rand.Rand
}

func New(id int, peers []int, transport Transport, storage Storage, rng *rand.Rand) *Raft {
	raft := Raft{
		id:          id,
		state:       follower,
		dead:        false,
		currentTerm: 0,
		log:         newLog(),
		votedFor:    noVote,
		peers:       peers,
		nextIndex:   make([]int, len(peers)),
		matchIndex:  make([]int, len(peers)),
		commitIndex: 0,
		lastApplied: 0,
		applyCh:     make(chan ApplyMsg),
		done:        make(chan struct{}),
		transport:   transport,
		storage:     storage,
		rng:         rng,
	}
	raft.readPersist()
	return &raft
}

func (r *Raft) Handle(method string, args any) any {
	switch method {
	case "RequestVote":
		r.mu.Lock()
		defer r.mu.Unlock()
		request := args.(RequestVoteArgs)
		reply := RequestVoteReply{
			Term:        r.currentTerm,
			VoteGranted: false,
		}
		if r.dead {
			return reply
		}
		if request.Term < r.currentTerm {
			return reply
		} else if request.Term > r.currentTerm {
			r.becomeFollowerLocked(request.Term)
		}

		if r.candidateUpToDateLocked(request.LastLogIndex, request.LastLogTerm) && (r.votedFor == noVote || r.votedFor == request.CandidateID) {
			r.votedFor = request.CandidateID
			r.resetElectionTimerLocked()
			r.persist()
			reply.VoteGranted = true
		}
		reply.Term = r.currentTerm
		return reply
	case "AppendEntries":
		r.mu.Lock()
		defer r.mu.Unlock()
		appendArgs := args.(AppendEntriesArgs)
		reply := AppendEntriesReply{Term: r.currentTerm, Success: false}
		if r.dead {
			return reply
		}
		if appendArgs.Term < r.currentTerm {
			return reply
		} else if appendArgs.Term > r.currentTerm {
			r.becomeFollowerLocked(appendArgs.Term)
			reply.Term = r.currentTerm
		}

		if appendArgs.Term == r.currentTerm && r.state == candidate {
			r.state = follower
		}

		r.resetElectionTimerLocked()

		if r.log.TermAt(appendArgs.PrevLogIndex) == appendArgs.PrevLogTerm {
			reply.Success = true
			if r.commitIndex < min(appendArgs.LeaderCommit, appendArgs.PrevLogIndex+len(appendArgs.Entries)) {
				r.commitIndex = min(appendArgs.LeaderCommit, appendArgs.PrevLogIndex+len(appendArgs.Entries))
			}

			changed := false
			for k, entry := range appendArgs.Entries {
				index := appendArgs.PrevLogIndex + 1 + k
				if r.log.TermAt(index) == -1 {
					r.log.Append(entry)
					changed = true
				} else {
					if r.log.TermAt(index) != entry.Term {
						r.log.TruncateFrom(index)
						r.log.Append(entry)
						changed = true
					} else {
						continue
					}
				}
			}
			if changed {
				r.persist()
			}
		} else {
			if appendArgs.PrevLogIndex > r.log.LastIndex() {
				reply.ConflictTerm = -1
				reply.ConflictIndex = r.log.LastIndex() + 1
			} else {
				reply.ConflictTerm = r.log.TermAt(appendArgs.PrevLogIndex)
				reply.ConflictIndex = r.log.firstIndexOfTerm(reply.ConflictTerm)
			}
		}

		return reply
	case "InstallSnapshot":
		return r.InstallSnapshot(args.(InstallSnapshotArgs))
	}
	return nil
}

func (r *Raft) Submit(cmd any) (index, term int, isLeader bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state == leader {
		r.log.Append(LogEntry{Term: r.currentTerm, Command: cmd})
		r.persist()
	}
	return r.log.LastIndex(), r.currentTerm, r.state == leader
}

func (r *Raft) GetState() (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.currentTerm, r.state == leader
}

func (r *Raft) Start() {
	r.mu.Lock()
	r.resetElectionTimerLocked()
	r.mu.Unlock()
	go r.ticker()
	go r.applier()
}

func (r *Raft) Kill() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.dead {
		close(r.done)
	}
	r.dead = true
}

func (r *Raft) ApplyCh() <-chan ApplyMsg {
	return r.applyCh
}

// caller must hold r.mu
func (r *Raft) candidateUpToDateLocked(lastLogIndex, lastLogTerm int) bool {
	if r.log.TermAt(r.log.LastIndex()) < lastLogTerm {
		return true
	} else if r.log.TermAt(r.log.LastIndex()) == lastLogTerm {
		return r.log.LastIndex() <= lastLogIndex
	}
	return false
}

func (r *Raft) applier() {
	for {
		r.mu.Lock()
		if r.dead {
			r.mu.Unlock()
			return
		}
		var snap *ApplyMsg
		if r.pendingSnapshot != nil {
			snap = r.pendingSnapshot
			r.pendingSnapshot = nil
		}
		msgs := r.collectApplyLocked()
		r.mu.Unlock()

		if snap != nil {
			select {
			case r.applyCh <- *snap:
			case <-r.done:
				return
			}
		}

		for _, m := range msgs {
			select {
			case r.applyCh <- m:
			case <-r.done:
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// caller must hold r.mu
func (r *Raft) collectApplyLocked() []ApplyMsg {
	n := r.commitIndex - r.lastApplied
	if n <= 0 {
		return []ApplyMsg{}
	}
	slice := r.log.Slice(r.lastApplied + 1)
	result := make([]ApplyMsg, n)
	for i := range result {
		result[i].Command = slice[i].Command
		result[i].Index = r.lastApplied + 1 + i
		result[i].CommandValid = true
	}
	if r.lastApplied < r.commitIndex {
		r.lastApplied = r.commitIndex
	}
	return result
}

// caller must hold r.mu
func (r *Raft) advanceCommitIndexLocked() {
	var cnt int
	for i := r.log.LastIndex(); i > r.commitIndex; i-- {
		if r.log.TermAt(i) < r.currentTerm {
			return
		}
		cnt = 1
		for _, j := range r.peers {
			if j == r.id {
				continue
			}
			if r.matchIndex[j] >= i {
				cnt++
			}
		}
		if cnt >= len(r.peers)/2+1 {
			r.commitIndex = i
			return
		}
	}
}

// caller must hold r.mu
func (r *Raft) buildAppendEntriesLocked(peer int) AppendEntriesArgs {
	index := r.nextIndex[peer] - 1
	return AppendEntriesArgs{
		Term:         r.currentTerm,
		LeaderID:     r.id,
		LeaderCommit: r.commitIndex,
		PrevLogIndex: index,
		PrevLogTerm:  r.log.TermAt(index),
		Entries:      r.log.Slice(index + 1),
	}
}

// caller must hold r.mu
func (r *Raft) handleAppendEntriesReplyLocked(peer int, args AppendEntriesArgs, reply AppendEntriesReply) {
	if reply.Term > r.currentTerm {
		r.becomeFollowerLocked(reply.Term)
		return
	}
	if r.state != leader || r.currentTerm != args.Term {
		return
	}
	if reply.Success {
		if r.matchIndex[peer] < args.PrevLogIndex+len(args.Entries) {
			r.matchIndex[peer] = args.PrevLogIndex + len(args.Entries)
			r.nextIndex[peer] = args.PrevLogIndex + len(args.Entries) + 1
			r.advanceCommitIndexLocked()
		}
	} else {
		var ni int
		if reply.ConflictTerm == -1 {
			ni = reply.ConflictIndex
		} else if last := r.log.lastIndexOfTerm(reply.ConflictTerm); last >= 0 {
			ni = last + 1
		} else {
			ni = reply.ConflictIndex
		}
		if ni < 1 {
			ni = 1
		}
		if ni < r.nextIndex[peer] {
			r.nextIndex[peer] = ni
		}
	}
}

// caller must hold r.mu
func (r *Raft) handleInstallSnapshotReplyLocked(peer int, args InstallSnapshotArgs, reply InstallSnapshotReply) {
	if reply.Term > r.currentTerm {
		r.becomeFollowerLocked(reply.Term)
		return
	}
	if r.state != leader || r.currentTerm != args.Term {
		return
	}
	if r.matchIndex[peer] < args.LastIncludedIndex {
		r.matchIndex[peer] = args.LastIncludedIndex
		r.nextIndex[peer] = args.LastIncludedIndex + 1
		r.advanceCommitIndexLocked()
	}
}

// caller must hold r.mu
func (r *Raft) resetElectionTimerLocked() {
	timeout := 150*time.Millisecond +
		time.Duration(r.rng.Int63n(150))*time.Millisecond
	r.electionDeadline = time.Now().Add(timeout)
}

// caller must hold r.mu
func (r *Raft) becomeFollowerLocked(term int) {
	wasLeader := r.state == leader
	r.currentTerm = term
	r.votedFor = noVote
	r.state = follower
	if wasLeader {
		r.resetElectionTimerLocked()
	}
	r.persist()
}

func (r *Raft) leaderLoop(term int) {
	for {
		r.mu.Lock()
		if r.dead {
			r.mu.Unlock()
			return
		}
		if r.state != leader || r.currentTerm != term {
			r.mu.Unlock()
			return
		}

		for _, v := range r.peers {
			if v == r.id {
				continue
			}
			if r.log.lastIncludedIndex > 0 && r.nextIndex[v] <= r.log.lastIncludedIndex {
				snapArgs := InstallSnapshotArgs{
					Term:              r.currentTerm,
					LeaderID:          r.id,
					LastIncludedIndex: r.log.lastIncludedIndex,
					LastIncludedTerm:  r.log.lastIncludedTerm,
					Data:              r.snapshot,
				}
				go func(peer int, args InstallSnapshotArgs) {
					var reply InstallSnapshotReply
					if r.transport.Call(peer, "InstallSnapshot", args, &reply) {
						r.mu.Lock()
						r.handleInstallSnapshotReplyLocked(peer, args, reply)
						r.mu.Unlock()
					}
				}(v, snapArgs)
				continue
			}
			args := r.buildAppendEntriesLocked(v)
			go func(peer int, args AppendEntriesArgs) {
				var reply AppendEntriesReply
				if r.transport.Call(peer, "AppendEntries", args, &reply) {
					r.mu.Lock()
					r.handleAppendEntriesReplyLocked(peer, args, reply)
					r.mu.Unlock()
				}
			}(v, args)
		}
		r.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}

}

// caller must hold r.mu
func (r *Raft) becomeLeaderLocked() {
	r.state = leader
	r.nextIndex = make([]int, len(r.peers))
	for i := range r.nextIndex {
		r.nextIndex[i] = r.log.LastIndex() + 1
	}
	r.matchIndex = make([]int, len(r.peers))
}

// caller must hold r.mu
func (r *Raft) startElectionLocked() {
	r.resetElectionTimerLocked()
	r.currentTerm++
	r.state = candidate
	r.votedFor = r.id
	r.persist()
	req := RequestVoteArgs{
		Term:         r.currentTerm,
		CandidateID:  r.id,
		LastLogIndex: r.log.LastIndex(),
		LastLogTerm:  r.log.TermAt(r.log.LastIndex()),
	}
	electionTerm := r.currentTerm
	votes := 1
	for _, v := range r.peers {
		if v == r.id {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if r.transport.Call(peer, "RequestVote", req, &reply) {
				r.mu.Lock()
				defer r.mu.Unlock()
				if reply.Term > r.currentTerm {
					r.becomeFollowerLocked(reply.Term)
					return
				}
				if r.currentTerm != electionTerm || r.state != candidate {
					return
				}
				if reply.VoteGranted {
					votes++
					if votes >= len(r.peers)/2+1 {
						r.becomeLeaderLocked()
						go r.leaderLoop(electionTerm)
					}
					return
				}
			}
		}(v)
	}
}

func (r *Raft) ticker() {
	for {
		r.mu.Lock()
		if r.dead {
			r.mu.Unlock()
			return
		}
		if time.Now().After(r.electionDeadline) && r.state != leader {
			r.startElectionLocked()
		}
		r.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}
