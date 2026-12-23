package kv

import (
	"encoding/gob"
	"raftkv/raft"
	"sync"
	"time"
)

type applyResult struct {
	clientID int64
	seq      int64
	value    string
}

const (
	OpGet = "Get"
	OpPut = "Put"
)

type Op struct {
	OpType   string // "Get" or "Put"
	Key      string
	Val      string
	ClientId int64
	Seq      int64
}

type KV struct {
	data     map[string]string
	lastSeen map[int64]int64
}

type Server struct {
	mu       sync.Mutex
	rf       *raft.Raft
	kv       *KV
	done     chan struct{}
	waiters  map[int]chan applyResult
	killOnce sync.Once
}

func NewServer(rf *raft.Raft) *Server {
	s := &Server{
		rf:      rf,
		kv:      New(),
		done:    make(chan struct{}),
		waiters: make(map[int]chan applyResult),
	}
	go s.applyLoop()
	return s
}

func (s *Server) Kill() {
	s.killOnce.Do(func() { close(s.done) })
}

func (s *Server) applyLoop() {
	for {
		select {
		case msg := <-s.rf.ApplyCh():
			if msg.CommandValid {
				op := msg.Command.(Op)
				result := s.kv.apply(op)
				s.mu.Lock()
				val, ok := s.waiters[msg.Index]
				delete(s.waiters, msg.Index)
				s.mu.Unlock()
				if ok {
					val <- applyResult{op.ClientId, op.Seq, result}
				}
			} else if msg.SnapshotValid {

			}
		case <-s.done:
			return
		}
	}
}

func (s *Server) propose(op Op) (string, bool) {
	index, _, isLeader := s.rf.Submit(op)
	if !isLeader {
		return "not leader", false
	}
	s.mu.Lock()
	ch := make(chan applyResult, 1)
	s.waiters[index] = ch
	s.mu.Unlock()
	select {
	case res := <-ch:
		if res.clientID == op.ClientId && res.seq == op.Seq {
			return res.value, true
		}
		return "", false
	case <-time.After(500 * time.Millisecond):
		s.mu.Lock()
		delete(s.waiters, index)
		s.mu.Unlock()
		return "", false
	}
}

func (s *Server) Put(clientId, seq int64, key, val string) (string, bool) {
	op := Op{
		OpType:   OpPut,
		Key:      key,
		Val:      val,
		ClientId: clientId,
		Seq:      seq,
	}
	return s.propose(op)
}

func (s *Server) Get(clientId, seq int64, key string) (string, bool) {
	op := Op{
		OpType:   OpGet,
		Key:      key,
		Val:      "",
		ClientId: clientId,
		Seq:      seq,
	}
	return s.propose(op)
}

func New() *KV {
	return &KV{
		data:     make(map[string]string),
		lastSeen: make(map[int64]int64),
	}
}

func (k *KV) apply(op Op) string {
	switch op.OpType {
	case OpPut:
		if op.Seq <= k.lastSeen[op.ClientId] {
			return ""
		}
		k.data[op.Key] = op.Val
		k.lastSeen[op.ClientId] = op.Seq
		return ""
	case OpGet:
		return k.data[op.Key]
	}
	return ""
}

func init() {
	gob.Register(Op{})
}
