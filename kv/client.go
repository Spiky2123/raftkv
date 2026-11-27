package kv

import "time"

type Clerk struct {
	servers  []*Server
	clientID int64
	seq      int64
	leader   int
}

func MakeClerk(servers []*Server, clientID int64) *Clerk {
	return &Clerk{
		servers:  servers,
		clientID: clientID,
		leader:   0,
	}
}

func (ck *Clerk) Get(key string) string {
	ck.seq++
	seq := ck.seq
	i := ck.leader
	for {
		if val, ok := ck.servers[i].Get(ck.clientID, seq, key); ok {
			ck.leader = i
			return val
		}
		i = (i + 1) % len(ck.servers)
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) string {
	ck.seq++
	seq := ck.seq
	i := ck.leader
	for {
		if val, ok := ck.servers[i].Put(ck.clientID, seq, key, value); ok {
			ck.leader = i
			return val
		}
		i = (i + 1) % len(ck.servers)
		time.Sleep(20 * time.Millisecond)
	}
}
