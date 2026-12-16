// Package replica joins a raft.Node to the kv state machine: it applies committed entries, completes the
// callbacks of waiting writes and reads, and compacts the log. Like the node it is single-threaded: the driver
// (the server's mutex, or the simulator's event loop) serialises every call, and callbacks run inside them.
package replica

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/sandeep2194/raftkv/internal/kv"
	"github.com/sandeep2194/raftkv/internal/raft"
)

// Errors that leave a write's outcome unknown: it may still commit or it may be lost.
var (
	ErrOverwritten   = errors.New("replica: the log entry was replaced by another leader's")
	ErrIndeterminate = errors.New("replica: outcome unknown")
)

// Options configures a Replica.
type Options struct {
	Node  *raft.Node
	Store *kv.Store
	Send  func([]raft.Message) // called with messages that are ready to go out; must not block
	// SnapshotEvery compacts the log once this many entries were applied since the last snapshot (0 = never).
	SnapshotEvery uint64
}

type waiter struct {
	term  uint64
	write func(kv.Result, error)
	conf  func(error)
}

type readWait struct {
	id    uint64
	key   string
	index uint64
	ready bool
	done  func(kv.Result, error)
}

// Replica is one cluster member's node plus state machine.
type Replica struct {
	node    *raft.Node
	store   *kv.Store
	send    func([]raft.Message)
	every   uint64
	applied uint64

	waiters  map[uint64]waiter // by log index
	reads    []*readWait       // in request order
	nextRead uint64
	leading  bool
}

// New restores the state machine from the node's snapshot and returns the replica.
func New(o Options) (*Replica, error) {
	r := &Replica{node: o.Node, store: o.Store, send: o.Send, every: o.SnapshotEvery, waiters: map[uint64]waiter{}}
	if snap := o.Node.Snapshot(); snap.Index > 0 {
		if err := r.store.Restore(snap.Data); err != nil {
			return nil, err
		}
		r.applied = snap.Index
	}
	return r, r.process()
}

// Node exposes the underlying node (status, tests).
func (r *Replica) Node() *raft.Node { return r.node }

// Store exposes the state machine (tests; production reads go through Read).
func (r *Replica) Store() *kv.Store { return r.store }

// Status summarises the node.
func (r *Replica) Status() raft.Status { return r.node.Status() }

// Tick advances the logical clock.
func (r *Replica) Tick() error {
	if err := r.node.Tick(); err != nil {
		return err
	}
	return r.process()
}

// Step delivers a peer message.
func (r *Replica) Step(m raft.Message) error {
	if err := r.node.Step(m); err != nil {
		return err
	}
	return r.process()
}

// Submit proposes a write. done runs exactly once: with the result once the command is applied, or with an
// error. A *raft.NotLeaderError means nothing was proposed; ErrOverwritten and ErrIndeterminate mean the
// command may or may not take effect, and the client should retry with the same ClientID and Seq.
func (r *Replica) Submit(cmd kv.Command, done func(kv.Result, error)) error {
	data, err := kv.Encode(cmd)
	if err != nil {
		done(kv.Result{}, err)
		return nil
	}
	index, term, err := r.node.Propose(data)
	if err != nil {
		done(kv.Result{}, err)
		return storageError(err)
	}
	r.waiters[index] = waiter{term: term, write: done}
	return r.process()
}

// ChangeMembership proposes adding or removing one voter. done runs when the change is committed.
func (r *Replica) ChangeMembership(next raft.Membership, done func(error)) error {
	index, err := r.node.ProposeMembership(next)
	if err != nil {
		done(err)
		return storageError(err)
	}
	r.waiters[index] = waiter{term: r.node.Status().Term, conf: done}
	return r.process()
}

// Read serves a linearizable read of key: it asks the node to confirm leadership, waits for the state machine
// to catch up to the commit index at that moment, then answers from local state.
func (r *Replica) Read(key string, done func(kv.Result, error)) error {
	r.nextRead++
	rw := &readWait{id: r.nextRead, key: key, done: done}
	if err := r.node.ReadIndex(rw.id); err != nil {
		done(kv.Result{}, err)
		return storageError(err)
	}
	r.reads = append(r.reads, rw)
	return r.process()
}

// storageError keeps only the errors that mean the node is broken, as opposed to "not the leader" and
// refused requests, which are reported through the callback alone.
func storageError(err error) error {
	var nl *raft.NotLeaderError
	if errors.As(err, &nl) || errors.Is(err, raft.ErrConfigChange) {
		return nil
	}
	return err
}

func (r *Replica) process() error {
	for {
		rd := r.node.Ready()
		if len(rd.Messages) == 0 && rd.Snapshot == nil && len(rd.CommittedEntries) == 0 && len(rd.ReadStates) == 0 {
			break
		}
		if len(rd.Messages) > 0 {
			r.send(rd.Messages)
		}
		if rd.Snapshot != nil {
			if err := r.store.Restore(rd.Snapshot.Data); err != nil {
				return err
			}
			r.applied = rd.Snapshot.Index
			r.failWaiters(func(index uint64) bool { return index <= rd.Snapshot.Index }, ErrIndeterminate)
		}
		for _, e := range rd.CommittedEntries {
			r.apply(e)
		}
		for _, rs := range rd.ReadStates {
			r.readState(rs)
		}
		r.serveReads()
		if err := r.maybeCompact(); err != nil {
			return err
		}
	}
	st := r.node.Status()
	if r.leading && st.State != raft.Leader {
		r.failWaiters(func(uint64) bool { return true }, raft.ErrLeadershipLost)
	}
	r.leading = st.State == raft.Leader
	return nil
}

func (r *Replica) apply(e raft.Entry) {
	var res kv.Result
	var applyErr error
	if e.Type == raft.EntryCommand {
		cmd, err := kv.Decode(e.Data)
		if err != nil {
			applyErr = err // deterministic on every replica: all of them skip the entry
		} else {
			res = r.store.Apply(cmd)
		}
	}
	r.applied = e.Index
	w, ok := r.waiters[e.Index]
	if !ok {
		return
	}
	delete(r.waiters, e.Index)
	if w.term != e.Term {
		applyErr = ErrOverwritten
	}
	switch {
	case w.write != nil:
		w.write(res, applyErr)
	case w.conf != nil:
		w.conf(applyErr)
	}
}

func (r *Replica) failWaiters(match func(index uint64) bool, err error) {
	for _, index := range slices.Sorted(maps.Keys(r.waiters)) {
		if !match(index) {
			continue
		}
		w := r.waiters[index]
		delete(r.waiters, index)
		switch {
		case w.write != nil:
			w.write(kv.Result{}, err)
		case w.conf != nil:
			w.conf(err)
		}
	}
}

func (r *Replica) readState(rs raft.ReadState) {
	for i, rw := range r.reads {
		if rw.id != rs.ID {
			continue
		}
		if rs.Err != nil {
			r.reads = slices.Delete(r.reads, i, i+1)
			rw.done(kv.Result{}, rs.Err)
			return
		}
		rw.index, rw.ready = rs.Index, true
		return
	}
}

func (r *Replica) serveReads() {
	remaining := r.reads[:0]
	var served []*readWait
	for _, rw := range r.reads {
		if rw.ready && rw.index <= r.applied {
			served = append(served, rw)
		} else {
			remaining = append(remaining, rw)
		}
	}
	r.reads = remaining
	for _, rw := range served {
		rw.done(r.store.Get(rw.key), nil)
	}
}

func (r *Replica) maybeCompact() error {
	if r.every == 0 || r.applied-r.node.Snapshot().Index < r.every {
		return nil
	}
	data, err := r.store.Snapshot()
	if err != nil {
		return err
	}
	if err := r.node.Compact(r.applied, data); err != nil {
		return fmt.Errorf("replica: compact: %w", err)
	}
	return nil
}
