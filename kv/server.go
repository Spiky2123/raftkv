package kv

import "encoding/gob"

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
