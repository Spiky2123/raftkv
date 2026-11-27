package kv

import (
	"math/rand"
	"testing"
	"time"

	"raftkv/labnet"
	"raftkv/raft"
	"raftkv/storage"
)

func makeKVCluster(t *testing.T, n int) []*Server {
	t.Helper()
	net := labnet.NewNetwork(1)
	peers := make([]int, n)
	for i := range peers {
		peers[i] = i
	}
	servers := make([]*Server, n)
	nodes := make([]*raft.Raft, n)
	for i := 0; i < n; i++ {
		rng := rand.New(rand.NewSource(int64(i)))
		rf := raft.New(i, peers, net.Endpoint(i), storage.NewMemory(), rng)
		net.Register(i, rf.Handle)
		nodes[i] = rf
		servers[i] = NewServer(rf)
	}
	for _, rf := range nodes {
		rf.Start()
	}
	t.Cleanup(func() {
		for i := range servers {
			servers[i].Kill()
			nodes[i].Kill()
		}
	})
	return servers
}

func leaderPut(t *testing.T, servers []*Server, key, val string) *Server {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range servers {
			if _, ok := s.Put(1, 1, key, val); ok {
				return s
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no server accepted the Put as leader")
	return nil
}

func TestPutGetSingleCommand(t *testing.T) {
	servers := makeKVCluster(t, 3)

	leader := leaderPut(t, servers, "x", "1")

	val, ok := leader.Get(1, 2, "x")
	if !ok {
		t.Fatal("Get on the leader was rejected")
	}
	if val != "1" {
		t.Fatalf("expected Get(\"x\") == \"1\", got %q", val)
	}
}

func TestApply(t *testing.T) {
	kv := New()

	putOp := Op{
		OpType:   OpPut,
		Key:      "x",
		Val:      "1",
		ClientId: 0,
		Seq:      1,
	}
	result := kv.apply(putOp)
	if result != "" {
		t.Fatal("expected Op \"Put\" to return \"\"")
	}

	getOp := Op{
		OpType:   OpGet,
		Key:      "x",
		Val:      "_",
		ClientId: 0,
		Seq:      2,
	}
	result = kv.apply(getOp)
	if result != "1" {
		t.Fatalf("expected get to return 1, got %v instead", result)
	}
}

func TestDedup(t *testing.T) {
	kv := New()

	putOp := Op{
		OpType:   OpPut,
		Key:      "x",
		Val:      "1",
		ClientId: 0,
		Seq:      1,
	}
	result := kv.apply(putOp)
	if result != "" {
		t.Fatal("expected Op \"Put\" to return \"\"")
	}

	putOp.Val = "2"
	result = kv.apply(putOp)
	if result != "" {
		t.Fatal("expected Op \"Put\" to return \"\"")
	}

	getOp := Op{
		OpType:   OpGet,
		Key:      "x",
		Val:      "_",
		ClientId: 0,
		Seq:      2,
	}
	result = kv.apply(getOp)
	if result != "1" {
		t.Fatalf("expected get to return 1, got %v instead", result)
	}
}
