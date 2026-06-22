package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/saurav-1907/raftkv/pb"
)

// DiskStorage persists Raft's required durable state using simple JSON files
// and a separate binary snapshot file.
//
// Files written:
//   - <dataDir>/raft_state.json   — currentTerm, votedFor, log entries
//   - <dataDir>/snapshot.bin      — the latest snapshot (if any)
//
// We don't fsync on every log append (a deviation from the strict paper
// requirements, noted in the PRD). Instead we sync on snapshot. For a
// benchmark-and-demo project this is acceptable; a production system would
// use a WAL with per-append fsync.
type DiskStorage struct {
	dataDir string
}

func NewDiskStorage(dataDir string) (*DiskStorage, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dataDir, err)
	}
	return &DiskStorage{dataDir: dataDir}, nil
}

type persistedRaftState struct {
	CurrentTerm       uint64      `json:"current_term"`
	VotedFor          string      `json:"voted_for"`
	LogEntries        []*logEntry `json:"log_entries"`
	SnapshotLastIndex uint64      `json:"snapshot_last_index"`
	SnapshotLastTerm  uint64      `json:"snapshot_last_term"`
}

type logEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data"`
}

func (s *DiskStorage) SavePersistentState(ps PersistentState) error {
	entries := make([]*logEntry, len(ps.LogEntries))
	for i, e := range ps.LogEntries {
		entries[i] = &logEntry{Index: e.Index, Term: e.Term, Data: e.Data}
	}

	state := &persistedRaftState{
		CurrentTerm: ps.CurrentTerm,
		VotedFor:    ps.VotedFor,
		LogEntries:  entries,
	}
	if ps.SnapshotMeta != nil {
		state.SnapshotLastIndex = ps.SnapshotMeta.LastIncludedIndex
		state.SnapshotLastTerm = ps.SnapshotMeta.LastIncludedTerm
	}

	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal raft state: %w", err)
	}

	tmpPath := filepath.Join(s.dataDir, "raft_state.json.tmp")
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return fmt.Errorf("write raft state: %w", err)
	}
	return os.Rename(tmpPath, filepath.Join(s.dataDir, "raft_state.json"))
}

func (s *DiskStorage) LoadPersistentState() (PersistentState, error) {
	path := filepath.Join(s.dataDir, "raft_state.json")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {

		return PersistentState{}, nil
	}
	if err != nil {
		return PersistentState{}, fmt.Errorf("read raft state: %w", err)
	}

	var state persistedRaftState
	if err := json.Unmarshal(data, &state); err != nil {
		return PersistentState{}, fmt.Errorf("unmarshal raft state: %w", err)
	}

	pbEntries := make([]*pb.Entry, len(state.LogEntries))
	for i, e := range state.LogEntries {
		pbEntries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
	}

	ps := PersistentState{
		CurrentTerm: state.CurrentTerm,
		VotedFor:    state.VotedFor,
		LogEntries:  pbEntries,
	}
	if state.SnapshotLastIndex > 0 {
		ps.SnapshotMeta = &SnapshotMetaOnDisk{
			LastIncludedIndex: state.SnapshotLastIndex,
			LastIncludedTerm:  state.SnapshotLastTerm,
		}
	}

	return ps, nil
}

func (s *DiskStorage) SaveSnapshot(snap *pb.SnapshotState) error {

	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	tmpPath := filepath.Join(s.dataDir, "snapshot.bin.tmp")
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open snapshot tmp file: %w", err)
	}

	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("write snapshot: %w", err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("sync snapshot: %w", err)
	}
	f.Close()

	return os.Rename(tmpPath, filepath.Join(s.dataDir, "snapshot.bin"))
}

func (s *DiskStorage) LoadSnapshot() (*pb.SnapshotState, error) {
	path := filepath.Join(s.dataDir, "snapshot.bin")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}

	var snap pb.SnapshotState
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot: %w", err)
	}
	return &snap, nil
}
