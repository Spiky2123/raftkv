package raft

import (
	"bytes"
	"encoding/gob"
)

func (r *Raft) encodeState() ([]byte, error) {
	buf := bytes.Buffer{}
	encoder := gob.NewEncoder(&buf)
	err := encoder.Encode(r.currentTerm)
	if err != nil {
		return nil, err
	}
	err = encoder.Encode(r.votedFor)
	if err != nil {
		return nil, err
	}
	err = r.log.encode(encoder)
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// caller must hold r.mu
func (r *Raft) persist() error {
	buf, err := r.encodeState()
	if err != nil {
		return err
	}
	r.storage.SaveState(buf)
	return nil
}

// caller must hold r.mu
func (r *Raft) persistWithSnapshotLocked() error {
	buf, err := r.encodeState()
	if err != nil {
		return err
	}
	r.storage.SaveStateAndSnapshot(buf, r.snapshot)
	return nil
}

func (r *Raft) readPersist() error {
	data := r.storage.LoadState()
	if len(data) == 0 {
		return nil
	}
	decoder := gob.NewDecoder(bytes.NewReader(data))
	err := decoder.Decode(&r.currentTerm)
	if err != nil {
		return err
	}
	err = decoder.Decode(&r.votedFor)
	if err != nil {
		return err
	}
	err = r.log.decode(decoder)
	if err != nil {
		return err
	}
	r.snapshot = r.storage.LoadSnapshot()
	r.lastApplied = r.log.lastIncludedIndex
	r.commitIndex = r.log.lastIncludedIndex
	return nil
}
