package kv

import "testing"

func TestApply(t *testing.T) {
	kv := New()

	putOp := Op{
		OpType:   OpPut,
		Key:      "x",
		Val:      "1",
		ClientId: 0,
		Seq:      0,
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
		Seq:      0,
	}
	result = kv.apply(getOp)
	if result != "1" {
		t.Fatalf("expected get to return 1, got %v instead", result)
	}
}
