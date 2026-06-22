package raft

import (
	"github.com/saurav-1907/raftkv/pb"
)

// RaftLog manages the Raft log entries with snapshot offset support.
//
// All index parameters are absolute Raft indices (1-based). Internally,
// entries are stored in a slice. When a snapshot is taken, entries up to
// snapshotLastIndex are discarded, and snapshotLastIndex / snapshotLastTerm
// are remembered so we can answer prevLogTerm queries that fall in the
// compacted range.
type RaftLog struct {
	entries []*pb.Entry

	snapshotLastIndex uint64
	snapshotLastTerm  uint64
}

func newRaftLog(entries []*pb.Entry, meta *SnapshotMetaOnDisk) *RaftLog {
	l := &RaftLog{}
	if meta != nil {
		l.snapshotLastIndex = meta.LastIncludedIndex
		l.snapshotLastTerm = meta.LastIncludedTerm
	}
	l.entries = entries
	return l
}

func (l *RaftLog) lastIndex() uint64 {
	if len(l.entries) == 0 {
		return l.snapshotLastIndex
	}
	return l.entries[len(l.entries)-1].Index
}

func (l *RaftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.snapshotLastTerm
	}
	return l.entries[len(l.entries)-1].Term
}

func (l *RaftLog) termAt(index uint64) (uint64, bool) {
	if index == l.snapshotLastIndex {
		return l.snapshotLastTerm, true
	}
	entry := l.entryAt(index)
	if entry == nil {
		return 0, false
	}
	return entry.Term, true
}

func (l *RaftLog) nextIndex() uint64 {
	return l.lastIndex() + 1
}

func (l *RaftLog) entryAt(index uint64) *pb.Entry {
	if index <= l.snapshotLastIndex {
		return nil
	}
	offset := int(index - l.snapshotLastIndex - 1)
	if offset < 0 || offset >= len(l.entries) {
		return nil
	}
	return l.entries[offset]
}

func (l *RaftLog) entriesFrom(fromIndex uint64) []*pb.Entry {
	if fromIndex <= l.snapshotLastIndex {
		return nil
	}
	offset := int(fromIndex - l.snapshotLastIndex - 1)
	if offset >= len(l.entries) {
		return nil
	}
	if offset < 0 {
		offset = 0
	}

	result := make([]*pb.Entry, len(l.entries)-offset)
	copy(result, l.entries[offset:])
	return result
}

func (l *RaftLog) allEntries() []*pb.Entry {
	result := make([]*pb.Entry, len(l.entries))
	copy(result, l.entries)
	return result
}

func (l *RaftLog) append(entry *pb.Entry) {
	l.entries = append(l.entries, entry)
}

func (l *RaftLog) truncateTo(lastKeptIndex uint64) {
	if lastKeptIndex < l.snapshotLastIndex {

		l.entries = nil
		return
	}
	keepCount := int(lastKeptIndex - l.snapshotLastIndex)
	if keepCount < len(l.entries) {
		l.entries = l.entries[:keepCount]
	}
}

func (l *RaftLog) compactThrough(lastIndex, lastTerm uint64) {
	if lastIndex <= l.snapshotLastIndex {
		return
	}

	discardCount := int(lastIndex - l.snapshotLastIndex)
	if discardCount >= len(l.entries) {
		l.entries = nil
	} else {

		remaining := make([]*pb.Entry, len(l.entries)-discardCount)
		copy(remaining, l.entries[discardCount:])
		l.entries = remaining
	}

	l.snapshotLastIndex = lastIndex
	l.snapshotLastTerm = lastTerm
}

func (l *RaftLog) installSnapshot(lastIndex, lastTerm uint64) {
	if lastIndex <= l.snapshotLastIndex {
		return
	}

	localTerm, ok := l.termAt(lastIndex)
	if ok && localTerm == lastTerm {
		l.compactThrough(lastIndex, lastTerm)
		return
	}

	l.entries = nil
	l.snapshotLastIndex = lastIndex
	l.snapshotLastTerm = lastTerm
}

func (l *RaftLog) snapshotIndex() uint64 {
	return l.snapshotLastIndex
}

func (l *RaftLog) snapshotTerm() uint64 {
	return l.snapshotLastTerm
}

func (l *RaftLog) firstIndexOfTerm(term uint64) uint64 {
	if term == l.snapshotLastTerm {
		return l.snapshotLastIndex
	}

	first := uint64(0)
	for _, e := range l.entries {
		if e.Term == term {
			if first == 0 || e.Index < first {
				first = e.Index
			}
		}
	}
	return first
}

func (l *RaftLog) lastIndexOfTerm(term uint64) uint64 {
	for i := len(l.entries) - 1; i >= 0; i-- {
		if l.entries[i].Term == term {
			return l.entries[i].Index
		}
		if l.entries[i].Term < term {
			break
		}
	}
	if term == l.snapshotLastTerm {
		return l.snapshotLastIndex
	}
	return 0
}

func (l *RaftLog) snapshotMeta() *SnapshotMetaOnDisk {
	if l.snapshotLastIndex == 0 {
		return nil
	}
	return &SnapshotMetaOnDisk{
		LastIncludedIndex: l.snapshotLastIndex,
		LastIncludedTerm:  l.snapshotLastTerm,
	}
}
