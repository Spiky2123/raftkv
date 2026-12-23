package raft

import (
	"encoding/gob"
)

type RequestVoteArgs struct {
	Term         int // The candidate's term
	CandidateID  int // ID of the node requesting the vote
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int  // Voter's term
	VoteGranted bool // true if the node voted for the candidate for this term
}

type AppendEntriesArgs struct {
	Term         int // Leader's term
	LeaderID     int // Leaders ID
	LeaderCommit int
	PrevLogTerm  int
	PrevLogIndex int
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term          int // Current term so a stale leader learns it's behind
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

type ApplyMsg struct {
	CommandValid bool
	Command      any
	Index        int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}
type InstallSnapshotReply struct {
	Term int
}

func init() {
	gob.Register(RequestVoteArgs{})
	gob.Register(AppendEntriesArgs{})
	gob.Register(LogEntry{})
	gob.Register(InstallSnapshotArgs{})
}
