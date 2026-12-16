// Package kv is the replicated state machine: a string-to-string map with compare-and-swap and
// per-client request de-duplication so a retried write is applied exactly once.
package kv

import (
	"encoding/json"
	"fmt"
	"sort"
)

// Op is the kind of a write command.
type Op string

// Write operations.
const (
	OpPut    Op = "put"
	OpDelete Op = "delete"
	OpCAS    Op = "cas"
)

// Valid reports whether o is a known operation.
func (o Op) Valid() bool {
	switch o {
	case OpPut, OpDelete, OpCAS:
		return true
	default:
		return false
	}
}

// Command is a write as it is stored in the Raft log.
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	// Expect is the current value a CAS requires; nil means the key must not exist.
	Expect *string `json:"expect,omitempty"`
	// ClientID and Seq identify a request for de-duplication. A client sends the same pair when it retries.
	// An empty ClientID opts out (the command is applied every time it appears in the log).
	ClientID string `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

// Result is the outcome of an applied command or a read.
type Result struct {
	Found   bool   `json:"found"`             // get: key exists; delete: key existed
	Value   string `json:"value,omitempty"`   // get: the value; cas: the value after the call
	Swapped bool   `json:"swapped,omitempty"` // cas: the swap happened
	Stale   bool   `json:"stale,omitempty"`   // the request's Seq was older than the client's latest: not applied
}

type session struct {
	Seq    uint64 `json:"seq"`
	Result Result `json:"result"`
}

// Store is the state machine. It is not safe for concurrent use; the replica serialises access.
type Store struct {
	data     map[string]string
	sessions map[string]session
}

// New returns an empty Store.
func New() *Store {
	return &Store{data: map[string]string{}, sessions: map[string]session{}}
}

// Encode serialises a command for the log.
func Encode(c Command) ([]byte, error) {
	if !c.Op.Valid() {
		return nil, fmt.Errorf("kv: unknown op %q", c.Op)
	}
	b, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("kv: encode command: %w", err)
	}
	return b, nil
}

// Decode parses a command from the log.
func Decode(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("kv: decode command: %w", err)
	}
	if !c.Op.Valid() {
		return Command{}, fmt.Errorf("kv: unknown op %q", c.Op)
	}
	return c, nil
}

// Apply executes a committed command.
func (s *Store) Apply(c Command) Result {
	if c.ClientID != "" {
		if sess, ok := s.sessions[c.ClientID]; ok {
			switch {
			case c.Seq == sess.Seq:
				return sess.Result // a retry of the request we already applied
			case c.Seq < sess.Seq:
				return Result{Stale: true} // the client has moved on; this is a late duplicate
			}
		}
	}
	res := s.execute(c)
	if c.ClientID != "" {
		s.sessions[c.ClientID] = session{Seq: c.Seq, Result: res}
	}
	return res
}

func (s *Store) execute(c Command) Result {
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
		return Result{Found: true, Value: c.Value}
	case OpDelete:
		_, existed := s.data[c.Key]
		delete(s.data, c.Key)
		return Result{Found: existed}
	case OpCAS:
		cur, exists := s.data[c.Key]
		match := (c.Expect == nil && !exists) || (c.Expect != nil && exists && cur == *c.Expect)
		if match {
			s.data[c.Key] = c.Value
			return Result{Found: true, Value: c.Value, Swapped: true}
		}
		return Result{Found: exists, Value: cur}
	}
	return Result{}
}

// Get reads a key from the local state. Callers wanting linearizability go through the replica.
func (s *Store) Get(key string) Result {
	v, ok := s.data[key]
	return Result{Found: ok, Value: v}
}

// Keys returns the keys in order (diagnostics and tests).
func (s *Store) Keys() []string {
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

type snapshot struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

// Snapshot serialises the whole state (JSON maps are written with sorted keys, so equal states give equal bytes).
func (s *Store) Snapshot() ([]byte, error) {
	b, err := json.Marshal(snapshot{Data: s.data, Sessions: s.sessions})
	if err != nil {
		return nil, fmt.Errorf("kv: snapshot: %w", err)
	}
	return b, nil
}

// Restore replaces the state with a snapshot taken by Snapshot.
func (s *Store) Restore(b []byte) error {
	var snap snapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return fmt.Errorf("kv: restore: %w", err)
	}
	if snap.Data == nil {
		snap.Data = map[string]string{}
	}
	if snap.Sessions == nil {
		snap.Sessions = map[string]session{}
	}
	s.data, s.sessions = snap.Data, snap.Sessions
	return nil
}
