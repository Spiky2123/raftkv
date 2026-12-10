package raft

import "encoding/gob"

type LogEntry struct {
	Term    int
	Command any
}

type Log struct {
	entries           []LogEntry
	lastIncludedIndex int
	lastIncludedTerm  int
}

func (l *Log) pos(index int) int {
	return index - l.lastIncludedIndex
}

func (l *Log) LastIndex() int {
	return l.lastIncludedIndex + (len(l.entries) - 1)
}

func (l *Log) TermAt(index int) int {
	if index == l.lastIncludedIndex {
		return l.lastIncludedTerm
	} else if index < l.lastIncludedIndex {
		return -1
	} else if len(l.entries) <= l.pos(index) || index < 0 {
		return -1
	}
	return l.entries[l.pos(index)].Term
}

func (l *Log) firstIndexOfTerm(term int) int {
	for i, v := range l.entries {
		if v.Term == term {
			return l.lastIncludedIndex + i
		}
	}
	return -1
}

func (l *Log) lastIndexOfTerm(term int) int {
	for i := len(l.entries) - 1; i >= 1; i-- {
		if l.entries[i].Term == term {
			return l.lastIncludedIndex + i
		}
	}
	return -1
}

func (l *Log) Append(entry LogEntry) int {
	l.entries = append(l.entries, entry)
	return l.LastIndex()
}

func (l *Log) TruncateFrom(index int) {
	p := l.pos(index)
	if len(l.entries) <= p || p <= 0 {
		return
	}
	l.entries = l.entries[:p]
}

func (l *Log) Slice(from int) []LogEntry {
	p := l.pos(from)
	s := make([]LogEntry, 0)
	if p <= 0 || p >= len(l.entries) {
		return s
	}
	s = make([]LogEntry, len(l.entries)-p)
	copy(s, l.entries[p:])
	return s
}

func (l *Log) compact(index, term int) {
	tail := l.Slice(index + 1)
	newEntries := make([]LogEntry, 1, len(tail)+1)
	newEntries[0] = LogEntry{Term: term}
	newEntries = append(newEntries, tail...)
	l.entries = newEntries
	l.lastIncludedIndex = index
	l.lastIncludedTerm = term
}

func (l *Log) encode(encoder *gob.Encoder) error {
	err := encoder.Encode(l.entries)
	if err != nil {
		return err
	}
	err = encoder.Encode(l.lastIncludedIndex)
	if err != nil {
		return err
	}
	err = encoder.Encode(l.lastIncludedTerm)
	if err != nil {
		return err
	}
	return nil
}

func (l *Log) decode(decoder *gob.Decoder) error {
	err := decoder.Decode(&l.entries)
	if err != nil {
		return err
	}
	err = decoder.Decode(&l.lastIncludedIndex)
	if err != nil {
		return err
	}
	err = decoder.Decode(&l.lastIncludedTerm)
	if err != nil {
		return err
	}
	return nil
}

func newLog() *Log {
	return &Log{entries: make([]LogEntry, 1)}
}
