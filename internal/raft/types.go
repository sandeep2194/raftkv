// Package raft is a from-scratch implementation of the Raft consensus algorithm.
//
// The Node is a pure, single-threaded state machine: it owns no goroutines, timers or sockets. A driver
// feeds it logical clock ticks (Tick), incoming messages (Step) and client requests (Propose, ReadIndex),
// then collects what to do next with Ready. That is what lets the same code run under a real network and
// under the deterministic simulator in internal/sim.
package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// EntryType says what a log entry carries.
type EntryType string

// Entry types.
const (
	EntryNoop    EntryType = "noop"    // appended by a new leader to commit entries of earlier terms
	EntryCommand EntryType = "command" // an opaque state-machine command
	EntryConfig  EntryType = "config"  // a Membership; in effect as soon as it is appended
)

// Valid reports whether t is a known entry type.
func (t EntryType) Valid() bool {
	switch t {
	case EntryNoop, EntryCommand, EntryConfig:
		return true
	default:
		return false
	}
}

// Entry is one log record. Index starts at 1.
type Entry struct {
	Index uint64    `json:"index"`
	Term  uint64    `json:"term"`
	Type  EntryType `json:"type"`
	Data  []byte    `json:"data,omitempty"`
}

// MsgType identifies a peer-to-peer message.
type MsgType string

// Message types.
const (
	MsgPreVote     MsgType = "prevote"
	MsgPreVoteResp MsgType = "prevote_resp"
	MsgVote        MsgType = "vote"
	MsgVoteResp    MsgType = "vote_resp"
	MsgApp         MsgType = "append"
	MsgAppResp     MsgType = "append_resp"
	MsgSnap        MsgType = "snapshot"
)

// Message is the single wire message; which fields matter depends on Type.
type Message struct {
	Type     MsgType `json:"type"`
	From     uint64  `json:"from"`
	To       uint64  `json:"to"`
	Term     uint64  `json:"term"`
	FromAddr string  `json:"from_addr,omitempty"` // lets a receiver that does not know the sender yet answer it

	// MsgVote, MsgPreVote.
	LastLogIndex uint64 `json:"last_log_index,omitempty"`
	LastLogTerm  uint64 `json:"last_log_term,omitempty"`

	// MsgApp.
	PrevLogIndex uint64  `json:"prev_log_index,omitempty"`
	PrevLogTerm  uint64  `json:"prev_log_term,omitempty"`
	Entries      []Entry `json:"entries,omitempty"`
	Commit       uint64  `json:"commit,omitempty"`
	Seq          uint64  `json:"seq,omitempty"` // leader round number, echoed in the response (ReadIndex)

	// MsgAppResp and the two vote responses.
	Reject     bool   `json:"reject,omitempty"`
	MatchIndex uint64 `json:"match_index,omitempty"`
	HintIndex  uint64 `json:"hint_index,omitempty"` // on reject: the follower's best guess for where logs agree

	// MsgSnap.
	Snapshot *Snapshot `json:"snapshot,omitempty"`
}

// Membership is the voting configuration: node id to advertised address.
type Membership struct {
	Voters map[uint64]string `json:"voters"`
}

// IDs returns the voter ids in ascending order.
func (m Membership) IDs() []uint64 {
	ids := make([]uint64, 0, len(m.Voters))
	for id := range m.Voters {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Has reports whether id is a voter.
func (m Membership) Has(id uint64) bool {
	_, ok := m.Voters[id]
	return ok
}

// Quorum is the size of a majority.
func (m Membership) Quorum() int { return len(m.Voters)/2 + 1 }

// Clone returns a deep copy.
func (m Membership) Clone() Membership {
	c := Membership{Voters: make(map[uint64]string, len(m.Voters))}
	for id, addr := range m.Voters {
		c.Voters[id] = addr
	}
	return c
}

func (m Membership) encode() []byte {
	b, err := json.Marshal(m)
	if err != nil {
		// Marshalling a map of integers to strings cannot fail.
		return nil
	}
	return b
}

func decodeMembership(b []byte) (Membership, error) {
	var m Membership
	if err := json.Unmarshal(b, &m); err != nil {
		return Membership{}, fmt.Errorf("decode membership: %w", err)
	}
	if m.Voters == nil {
		m.Voters = map[uint64]string{}
	}
	return m, nil
}

// Snapshot is the state machine at Index plus the membership in effect there.
type Snapshot struct {
	Index      uint64     `json:"index"`
	Term       uint64     `json:"term"`
	Membership Membership `json:"membership"`
	Data       []byte     `json:"data,omitempty"`
}

// HardState is what must survive a restart before a message that depends on it is sent.
type HardState struct {
	Term uint64 `json:"term"`
	Vote uint64 `json:"vote"`
}

// ReadState answers a ReadIndex request: the state machine may serve the read once it has applied Index.
type ReadState struct {
	ID    uint64
	Index uint64
	Err   error // set when leadership was lost before the read was confirmed
}

// NotLeaderError is returned by requests that only a leader can take. Leader is 0 when unknown.
type NotLeaderError struct{ Leader uint64 }

func (e *NotLeaderError) Error() string {
	if e.Leader == 0 {
		return "raft: not the leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not the leader (leader is node %d)", e.Leader)
}

// Errors reported by the node.
var (
	// ErrLeadershipLost is reported for requests that were in flight when the node stepped down.
	ErrLeadershipLost = errors.New("raft: leadership lost")
	// ErrConfigChange is returned for a membership change that is not allowed right now.
	ErrConfigChange = errors.New("raft: membership change refused")
	// ErrCorrupt is returned when the node detects a violated invariant; the process must stop.
	ErrCorrupt = errors.New("raft: invariant violated")
)
