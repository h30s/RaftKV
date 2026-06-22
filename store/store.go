// Package store implements the key-value state machine that sits on top of Raft.
//
// The Store applies committed log entries in index order and answers read
// requests after the ReadIndex protocol confirms it is safe to do so.
// It also manages the snapshot trigger: when the Raft log exceeds the
// configured threshold, the Store serializes its current state and hands it
// to the Raft layer for compaction.
package store

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"

	"github.com/saurav-1907/raftkv/raft"
)

// Command types stored in each Raft log entry's Data field.
const (
	CmdPut    = "put"
	CmdDelete = "delete"
)

// Command is the payload serialized into a Raft log entry.
type Command struct {
	Op    string
	Key   string
	Value string
}

type waiter struct {
	targetIndex uint64
	done        chan struct{}
}

// Store is the KV state machine. It is the only consumer of Node.ApplyChannel().
type Store struct {
	mu sync.Mutex
	kv map[string]string

	lastAppliedIndex uint64
	lastAppliedTerm  uint64

	waiters []waiter

	entriesSinceSnapshot int

	node              *raft.Node
	snapshotThreshold int
	logger            *slog.Logger
}

// NewStore creates a Store backed by the given Raft node.
func NewStore(node *raft.Node, snapshotThreshold int) *Store {
	return &Store{
		kv:                make(map[string]string),
		node:              node,
		snapshotThreshold: snapshotThreshold,
		logger:            slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})).With("component", "store"),
	}
}

// Start launches the apply loop. Must be called after node.Start().
func (s *Store) Start() {
	go s.applyLoop()
}

// Get returns the value for key, or ("", false) if the key doesn't exist.
// It first confirms that this node is still the leader via ReadIndex,
// ensuring linearizable reads even under concurrent leadership changes.
func (s *Store) Get(ctx context.Context, key string) (string, bool, error) {

	readIndex, err := s.node.ReadIndex(ctx)
	if err != nil {
		return "", false, err
	}
	if err := s.waitForIndex(ctx, readIndex); err != nil {
		return "", false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	val, ok := s.kv[key]
	return val, ok, nil
}

// Put proposes a Put command through Raft and waits for it to be committed and applied.
func (s *Store) Put(ctx context.Context, key, value string) error {
	return s.propose(ctx, Command{Op: CmdPut, Key: key, Value: value})
}

// Delete proposes a Delete command through Raft and waits for it to commit.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.propose(ctx, Command{Op: CmdDelete, Key: key})
}

func (s *Store) propose(ctx context.Context, cmd Command) error {
	data, err := encodeCommand(cmd)
	if err != nil {
		return fmt.Errorf("encode command: %w", err)
	}

	index, _, err := s.node.Submit(data)
	if err != nil {
		return err
	}

	return s.waitForIndex(ctx, index)
}

func (s *Store) waitForIndex(ctx context.Context, targetIndex uint64) error {
	s.mu.Lock()
	if s.lastAppliedIndex >= targetIndex {
		s.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	s.waiters = append(s.waiters, waiter{targetIndex: targetIndex, done: ch})
	s.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		remaining := s.waiters[:0]
		for _, w := range s.waiters {
			if w.done != ch {
				remaining = append(remaining, w)
			}
		}
		s.waiters = remaining
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *Store) applyLoop() {
	for entry := range s.node.ApplyChannel() {
		s.applyEntry(entry)
	}
}

func (s *Store) applyEntry(entry raft.AppliedEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entry.Snapshot {
		if err := s.restoreFromSnapshotLocked(entry.Data); err != nil {
			s.logger.Error("failed to restore from snapshot", "err", err)
		}
		s.entriesSinceSnapshot = 0
	} else if len(entry.Data) > 0 {
		cmd, err := decodeCommand(entry.Data)
		if err != nil {
			s.logger.Error("failed to decode command", "index", entry.Index, "err", err)
		} else {
			s.applyCommandLocked(cmd)
		}
		s.entriesSinceSnapshot++
	} else if !entry.Snapshot {
		s.entriesSinceSnapshot++
	}

	s.lastAppliedIndex = entry.Index
	s.lastAppliedTerm = entry.Term

	remaining := s.waiters[:0]
	for _, w := range s.waiters {
		if w.targetIndex <= s.lastAppliedIndex {
			close(w.done)
		} else {
			remaining = append(remaining, w)
		}
	}
	s.waiters = remaining

	if s.entriesSinceSnapshot >= s.snapshotThreshold {
		s.entriesSinceSnapshot = 0
		kvCopy := make(map[string]string, len(s.kv))
		for k, v := range s.kv {
			kvCopy[k] = v
		}
		lastApplied := s.lastAppliedIndex
		lastAppliedTerm := s.lastAppliedTerm
		go s.takeSnapshot(kvCopy, lastApplied, lastAppliedTerm)
	}
}

func (s *Store) applyCommandLocked(cmd Command) {
	switch cmd.Op {
	case CmdPut:
		s.kv[cmd.Key] = cmd.Value
	case CmdDelete:
		delete(s.kv, cmd.Key)
	default:
		s.logger.Warn("unknown command op", "op", cmd.Op)
	}
}

type snapshotPayload struct {
	KV map[string]string `json:"kv"`
}

func (s *Store) takeSnapshot(kv map[string]string, lastAppliedIndex uint64, lastAppliedTerm uint64) {
	data, err := json.Marshal(snapshotPayload{KV: kv})
	if err != nil {
		s.logger.Error("failed to marshal snapshot", "err", err)
		return
	}

	err = s.node.InstallApplicationSnapshot(raft.SnapshotMeta{
		LastIncludedIndex: lastAppliedIndex,
		LastIncludedTerm:  lastAppliedTerm,
		Data:              data,
	})
	if err != nil {
		s.logger.Error("failed to install snapshot into Raft", "err", err)
	}
}

func (s *Store) restoreFromSnapshotLocked(data []byte) error {
	var payload snapshotPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("unmarshal snapshot: %w", err)
	}
	s.kv = payload.KV
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	return nil
}

func encodeCommand(cmd Command) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(cmd); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeCommand(data []byte) (Command, error) {
	var cmd Command
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&cmd); err != nil {
		return Command{}, err
	}
	return cmd, nil
}

func init() {
	gob.Register(Command{})
}
