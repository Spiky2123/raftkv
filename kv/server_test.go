package kv

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"raftkv/labnet"
	"raftkv/raft"
	"raftkv/storage"
)

type kvCluster struct {
	t       *testing.T
	net     *labnet.Network
	peers   []int
	stores  []*storage.Memory
	nodes   []*raft.Raft
	servers []*Server
	n       int
}

func makeKVCluster(t *testing.T, n int) *kvCluster {
	t.Helper()
	net := labnet.NewNetwork(1)
	peers := make([]int, n)
	for i := range peers {
		peers[i] = i
	}
	servers := make([]*Server, n)
	nodes := make([]*raft.Raft, n)
	stores := make([]*storage.Memory, n)
	for i := 0; i < n; i++ {
		rng := rand.New(rand.NewSource(int64(i)))
		stores[i] = storage.NewMemory()
		rf := raft.New(i, peers, net.Endpoint(i), stores[i], rng)
		net.Register(i, rf.Handle)
		nodes[i] = rf
		servers[i] = NewServer(rf)
	}
	for _, rf := range nodes {
		rf.Start()
	}
	c := &kvCluster{t: t, net: net, peers: peers, stores: stores, nodes: nodes, servers: servers, n: n}
	t.Cleanup(c.shutdown)
	return c
}

func (c *kvCluster) shutdown() {
	for i := range c.servers {
		c.servers[i].Kill()
		c.nodes[i].Kill()
	}
}

func (c *kvCluster) kill(i int) {
	c.nodes[i].Kill()
	c.servers[i].Kill()
	c.net.Unregister(i)
}

func (c *kvCluster) restart(i int) {
	rng := rand.New(rand.NewSource(int64(i)))
	rf := raft.New(i, c.peers, c.net.Endpoint(i), c.stores[i], rng)
	c.net.Register(i, rf.Handle)
	c.nodes[i] = rf
	c.servers[i] = NewServer(rf)
	rf.Start()
}

func (c *kvCluster) findLeader() int {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, rf := range c.nodes {
			if _, isLeader := rf.GetState(); isLeader {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return -1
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
	c := makeKVCluster(t, 3)

	leader := leaderPut(t, c.servers, "x", "1")

	val, ok := leader.Get(1, 2, "x")
	if !ok {
		t.Fatal("Get on the leader was rejected")
	}
	if val != "1" {
		t.Fatalf("expected Get(\"x\") == \"1\", got %q", val)
	}
}

func TestClerkSurvivesLeaderKill(t *testing.T) {
	c := makeKVCluster(t, 3)
	ck := MakeClerk(c.servers, 1)

	ck.Put("x", "1")
	if got := ck.Get("x"); got != "1" {
		t.Fatalf("before kill: Get(x) = %q, want 1", got)
	}

	c.kill(c.findLeader())

	ck.Put("x", "2")
	if got := ck.Get("x"); got != "2" {
		t.Fatalf("after kill: Get(x) = %q, want 2", got)
	}
	ck.Put("y", "9")
	if got := ck.Get("y"); got != "9" {
		t.Fatalf("after kill: Get(y) = %q, want 9", got)
	}
}

func TestConcurrentClientsIndependentKeys(t *testing.T) {
	c := makeKVCluster(t, 3)

	const clients = 5
	const writes = 10
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := MakeClerk(c.servers, int64(ci+1))
			key := fmt.Sprintf("k%d", ci)
			for w := 0; w < writes; w++ {
				ck.Put(key, fmt.Sprintf("%d", w))
			}
		}(ci)
	}
	wg.Wait()

	reader := MakeClerk(c.servers, 1000)
	for ci := 0; ci < clients; ci++ {
		key := fmt.Sprintf("k%d", ci)
		want := fmt.Sprintf("%d", writes-1)
		if got := reader.Get(key); got != want {
			t.Fatalf("key %s = %q, want %q", key, got, want)
		}
	}
}

func TestNoLostOrDoubledUpdates(t *testing.T) {
	c := makeKVCluster(t, 3)

	const clients = 4
	const writes = 15
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := MakeClerk(c.servers, int64(ci+1))
			key := fmt.Sprintf("k%d", ci)
			for w := 0; w < writes; w++ {
				ck.Put(key, fmt.Sprintf("%d", w+1))
			}
		}(ci)
	}
	wg.Wait()

	reader := MakeClerk(c.servers, 2000)
	for ci := 0; ci < clients; ci++ {
		key := fmt.Sprintf("k%d", ci)
		want := fmt.Sprintf("%d", writes)
		if got := reader.Get(key); got != want {
			t.Fatalf("key %s final count = %q, want %q", key, got, want)
		}
	}
}

func TestDurabilityAcrossRestart(t *testing.T) {
	c := makeKVCluster(t, 3)
	ck := MakeClerk(c.servers, 1)

	ck.Put("a", "1")
	ck.Put("b", "2")

	leader := c.findLeader()
	c.kill(leader)
	ck.Put("c", "3")
	c.restart(leader)

	time.Sleep(500 * time.Millisecond)

	for _, kv := range [][2]string{{"a", "1"}, {"b", "2"}, {"c", "3"}} {
		if got := ck.Get(kv[0]); got != kv[1] {
			t.Fatalf("after restart: Get(%s) = %q, want %q", kv[0], got, kv[1])
		}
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
