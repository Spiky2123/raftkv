package kv

import (
	"encoding/gob"
	"raftkv/raft"
	"sync"
)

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
	data map[string]string
}

type Server struct {
	mu      sync.Mutex
	rf      *raft.Raft
	kv      *KV
	done    chan struct{}
	waiters map[int]chan string
}

func NewServer(rf *raft.Raft) *Server {
	s := &Server{
		rf:      rf,
		kv:      New(),
		done:    make(chan struct{}),
		waiters: make(map[int]chan string),
	}
	go s.applyLoop()
	return s
}

func (s *Server) Kill() {
	close(s.done)
}

func (s *Server) applyLoop() {
	for {
		select {
		case msg := <-s.rf.ApplyCh():
			op := msg.Command.(Op)
			result := s.kv.apply(op)
			s.mu.Lock()
			val, ok := s.waiters[msg.Index]
			delete(s.waiters, msg.Index)
			s.mu.Unlock()
			if ok {
				val <- result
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
	ch := make(chan string, 1)
	s.waiters[index] = ch
	s.mu.Unlock()
	result := <-ch
	return result, true
}

func (s *Server) Put(key, val string) (string, bool) {
	op := Op{
		OpType:   OpPut,
		Key:      key,
		Val:      val,
		ClientId: 0,
		Seq:      0,
	}
	return s.propose(op)
}

func (s *Server) Get(key string) (string, bool) {
	op := Op{
		OpType:   OpGet,
		Key:      key,
		Val:      "",
		ClientId: 0,
		Seq:      0,
	}
	return s.propose(op)
}

func New() *KV {
	return &KV{data: make(map[string]string)}
}

func (k *KV) apply(op Op) string {
	switch op.OpType {
	case OpPut:
		k.data[op.Key] = op.Val
		return ""
	case OpGet:
		return k.data[op.Key]
	}
	return ""
}

func init() {
	gob.Register(Op{})
}
