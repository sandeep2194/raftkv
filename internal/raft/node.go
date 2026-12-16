package raft

import (
	"cmp"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// State is a node's role.
type State string

// Roles.
const (
	Follower     State = "follower"
	PreCandidate State = "pre-candidate"
	Candidate    State = "candidate"
	Leader       State = "leader"
)

// Options configures a Node.
type Options struct {
	ID      uint64
	Addr    string  // this node's advertised address, stamped on outgoing messages
	Storage Storage // required

	// Bootstrap is the initial voter set for a brand-new cluster. Every initial node must pass the same value
	// (it becomes the same committed log entry on each). Leave nil for a node that will be added later.
	Bootstrap *Membership

	ElectionTicks    int // a follower campaigns after a random 1x-2x of this many ticks without a leader (default 10)
	HeartbeatTicks   int // the leader sends an append at least this often (default 2)
	MaxEntriesPerMsg int // default 64
	Rand             *rand.Rand
}

// Ready is what the driver has to act on after feeding the node something.
type Ready struct {
	Messages         []Message   // send these (everything they depend on is already durable)
	Snapshot         *Snapshot   // restore the state machine from this before applying CommittedEntries
	CommittedEntries []Entry     // apply these, in order
	ReadStates       []ReadState // reads that may now be served (once applied >= Index) or failed
}

// Status is a read-only summary for monitoring and tests.
type Status struct {
	ID         uint64     `json:"id"`
	State      State      `json:"state"`
	Term       uint64     `json:"term"`
	Leader     uint64     `json:"leader"`
	Commit     uint64     `json:"commit"`
	Applied    uint64     `json:"applied"`
	LastIndex  uint64     `json:"last_index"`
	SnapIndex  uint64     `json:"snap_index"`
	Membership Membership `json:"membership"`
}

type progress struct {
	match, next uint64
	ackSeq      uint64 // highest leader round the peer has acknowledged
	active      bool   // heard from since the last quorum check
	snapSent    int    // tick at which a snapshot was last sent (0 = never)
}

type pendingRead struct {
	id    uint64
	index uint64
	seq   uint64
}

// Node is one Raft participant. It is not safe for concurrent use.
type Node struct {
	opts    Options
	storage Storage
	rng     *rand.Rand

	state  State
	term   uint64
	vote   uint64
	leader uint64

	snap    Snapshot
	entries []Entry // entries[i].Index == snap.Index+1+i
	commit  uint64
	applied uint64

	members      Membership
	membersIndex uint64 // index of the config entry in effect (0 or snap.Index when it comes from the snapshot)

	ticks            int
	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int

	votes    map[uint64]bool
	progress map[uint64]*progress
	noop     uint64 // index of this leader's first entry
	seq      uint64 // leader round counter for ReadIndex

	readsWaiting []uint64      // reads received before the leader's first entry committed
	readsActive  []pendingRead // reads waiting for a quorum to confirm leadership

	msgs        []Message
	readStates  []ReadState
	pendingSnap *Snapshot
	failure     error
}

// New restores a node from opts.Storage, bootstrapping it when the storage is empty and opts.Bootstrap is set.
func New(opts Options) (*Node, error) {
	if opts.ID == 0 {
		return nil, errors.New("raft: node id must be non-zero")
	}
	if opts.Storage == nil {
		return nil, errors.New("raft: storage is required")
	}
	if opts.ElectionTicks <= 0 {
		opts.ElectionTicks = 10
	}
	if opts.HeartbeatTicks <= 0 {
		opts.HeartbeatTicks = 2
	}
	if opts.HeartbeatTicks >= opts.ElectionTicks {
		return nil, errors.New("raft: heartbeat ticks must be below election ticks")
	}
	if opts.MaxEntriesPerMsg <= 0 {
		opts.MaxEntriesPerMsg = 64
	}
	if opts.Rand == nil {
		opts.Rand = rand.New(rand.NewPCG(opts.ID, 0x9e3779b97f4a7c15))
	}
	p, err := opts.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load storage: %w", err)
	}
	n := &Node{
		opts: opts, storage: opts.Storage, rng: opts.Rand, state: Follower,
		term: p.HardState.Term, vote: p.HardState.Vote,
		snap: p.Snapshot, entries: p.Entries,
	}
	n.commit, n.applied = n.snap.Index, n.snap.Index
	for i, e := range n.entries {
		if e.Index != n.snap.Index+1+uint64(i) {
			return nil, fmt.Errorf("raft: stored log is not contiguous at position %d: %w", i, ErrCorrupt)
		}
	}
	if n.term == 0 && len(n.entries) == 0 && n.snap.Index == 0 && opts.Bootstrap != nil {
		if err := n.bootstrap(*opts.Bootstrap); err != nil {
			return nil, err
		}
	}
	n.refreshMembers()
	n.resetElection()
	return n, nil
}

// bootstrap writes the initial configuration as entry 1 of term 1, identical on every initial node, so it is
// committed by construction.
func (n *Node) bootstrap(m Membership) error {
	if len(m.Voters) == 0 {
		return errors.New("raft: bootstrap membership is empty")
	}
	n.term = 1
	if err := n.storage.SaveHardState(HardState{Term: 1}); err != nil {
		return fmt.Errorf("raft: bootstrap: %w", err)
	}
	if err := n.storeEntries([]Entry{{Index: 1, Term: 1, Type: EntryConfig, Data: m.Clone().encode()}}); err != nil {
		return fmt.Errorf("raft: bootstrap: %w", err)
	}
	n.commit = 1
	return nil
}

// ---- small helpers ----

func (n *Node) lastIndex() uint64 { return n.snap.Index + uint64(len(n.entries)) }

func (n *Node) lastTerm() uint64 {
	t, _ := n.termAt(n.lastIndex())
	return t
}

func (n *Node) termAt(i uint64) (uint64, bool) {
	if i == n.snap.Index {
		return n.snap.Term, true
	}
	if i < n.snap.Index || i > n.lastIndex() {
		return 0, false
	}
	return n.entries[i-n.snap.Index-1].Term, true
}

func (n *Node) self() uint64 { return n.opts.ID }

func (n *Node) isVoter() bool { return n.members.Has(n.opts.ID) }

func (n *Node) resetElection() {
	n.electionElapsed = 0
	n.electionTimeout = n.opts.ElectionTicks + n.rng.IntN(n.opts.ElectionTicks)
}

// hearingFromLeader is the leader-stickiness test: while a leader is believed alive, votes for others are
// refused. It is what keeps removed or partitioned servers from deposing a healthy leader.
func (n *Node) hearingFromLeader() bool {
	return n.leader != 0 && n.electionElapsed < n.opts.ElectionTicks
}

func (n *Node) logUpToDate(index, term uint64) bool {
	lt := n.lastTerm()
	return term > lt || (term == lt && index >= n.lastIndex())
}

func (n *Node) send(m Message) {
	m.From, m.FromAddr, m.Term = n.opts.ID, n.opts.Addr, cmp.Or(m.Term, n.term)
	n.msgs = append(n.msgs, m)
}

func (n *Node) persistHard() error {
	if err := n.storage.SaveHardState(HardState{Term: n.term, Vote: n.vote}); err != nil {
		return fmt.Errorf("raft: persist hard state: %w", err)
	}
	return nil
}

// storeEntries makes es the tail of the log from es[0].Index on (dropping any conflicting suffix), durably.
func (n *Node) storeEntries(es []Entry) error {
	if len(es) == 0 {
		return nil
	}
	first := es[0].Index
	if first <= n.snap.Index || first > n.lastIndex()+1 {
		return fmt.Errorf("raft: append at %d outside log (%d, %d]: %w", first, n.snap.Index, n.lastIndex()+1, ErrCorrupt)
	}
	if err := n.storage.Append(es); err != nil {
		return fmt.Errorf("raft: persist entries: %w", err)
	}
	n.entries = append(slices.Clone(n.entries[:first-n.snap.Index-1]), es...)
	return nil
}

func (n *Node) refreshMembers() {
	for i := len(n.entries) - 1; i >= 0; i-- {
		if n.entries[i].Type != EntryConfig {
			continue
		}
		if m, err := decodeMembership(n.entries[i].Data); err == nil {
			n.members, n.membersIndex = m, n.entries[i].Index
			return
		}
	}
	n.members, n.membersIndex = n.snap.Membership.Clone(), n.snap.Index
}

func (n *Node) membersAt(index uint64) Membership {
	for i := index - n.snap.Index; i > 0; i-- {
		e := n.entries[i-1]
		if e.Type != EntryConfig {
			continue
		}
		if m, err := decodeMembership(e.Data); err == nil {
			return m
		}
	}
	return n.snap.Membership.Clone()
}

func (n *Node) peerIDs() []uint64 {
	ids := make([]uint64, 0, len(n.progress))
	for id := range n.progress {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// ---- driver API ----

// Status returns a summary of the node.
func (n *Node) Status() Status {
	return Status{
		ID: n.opts.ID, State: n.state, Term: n.term, Leader: n.leader, Commit: n.commit, Applied: n.applied,
		LastIndex: n.lastIndex(), SnapIndex: n.snap.Index, Membership: n.members.Clone(),
	}
}

// Snapshot returns the latest snapshot the node holds (Index 0 when none).
func (n *Node) Snapshot() Snapshot { return n.snap }

// Ready drains the output accumulated since the last call. The caller must apply Snapshot and
// CommittedEntries to its state machine, in that order, before the next call to Compact.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs, ReadStates: n.readStates, Snapshot: n.pendingSnap}
	n.msgs, n.readStates, n.pendingSnap = nil, nil, nil
	if n.commit > n.applied {
		lo, hi := n.applied-n.snap.Index, n.commit-n.snap.Index
		rd.CommittedEntries = slices.Clone(n.entries[lo:hi])
		n.applied = n.commit
	}
	return rd
}

// Tick advances the logical clock by one.
func (n *Node) Tick() error {
	if n.failure != nil {
		return n.failure
	}
	n.ticks++
	var err error
	if n.state == Leader {
		err = n.tickLeader()
	} else {
		n.electionElapsed++
		if n.electionElapsed >= n.electionTimeout && n.isVoter() {
			err = n.campaign(true)
		}
	}
	if err != nil {
		return err
	}
	return n.failure
}

func (n *Node) tickLeader() error {
	n.heartbeatElapsed++
	n.electionElapsed++
	if n.electionElapsed >= n.opts.ElectionTicks {
		n.electionElapsed = 0
		if !n.quorumActive() {
			n.becomeFollower(n.term, 0)
			return nil
		}
	}
	if n.heartbeatElapsed >= n.opts.HeartbeatTicks {
		n.heartbeatElapsed = 0
		n.broadcastApp()
	}
	return nil
}

// quorumActive is CheckQuorum: a leader that has not heard from a majority for a whole election timeout
// steps down instead of lingering as a stale leader.
func (n *Node) quorumActive() bool {
	active := 0
	for _, id := range n.members.IDs() {
		if id == n.self() || n.progress[id] != nil && n.progress[id].active {
			active++
		}
	}
	for _, p := range n.progress {
		p.active = false
	}
	return active >= n.members.Quorum()
}

// Propose appends a state-machine command to the log. Only the leader accepts it; the entry is committed
// when it shows up in Ready.CommittedEntries (or lost if another leader overwrites that index).
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.failure != nil {
		return 0, 0, n.failure
	}
	if n.state != Leader {
		return 0, 0, &NotLeaderError{Leader: n.leader}
	}
	return n.appendAsLeader(Entry{Type: EntryCommand, Data: data})
}

func (n *Node) appendAsLeader(e Entry) (uint64, uint64, error) {
	e.Index, e.Term = n.lastIndex()+1, n.term
	if err := n.storeEntries([]Entry{e}); err != nil {
		return 0, 0, err
	}
	if err := n.maybeCommit(); err != nil {
		return 0, 0, err
	}
	n.broadcastApp()
	return e.Index, e.Term, nil
}

// ProposeMembership appends a configuration change that adds or removes exactly one voter. Single-server
// changes are safe because any majority of the old and of the new configuration overlap; the leader also
// waits until it has committed an entry of its own term and until the previous change has committed.
func (n *Node) ProposeMembership(next Membership) (uint64, error) {
	if n.state != Leader {
		return 0, &NotLeaderError{Leader: n.leader}
	}
	if n.commit < n.noop {
		return 0, fmt.Errorf("%w: leader has not committed an entry of its term yet", ErrConfigChange)
	}
	if n.membersIndex > n.commit {
		return 0, fmt.Errorf("%w: previous change is not committed yet", ErrConfigChange)
	}
	if len(next.Voters) == 0 {
		return 0, fmt.Errorf("%w: the cluster cannot be empty", ErrConfigChange)
	}
	changed := 0
	for id, addr := range next.Voters {
		if old, ok := n.members.Voters[id]; !ok {
			changed++
		} else if old != addr {
			return 0, fmt.Errorf("%w: node %d changes address", ErrConfigChange, id)
		}
	}
	for id := range n.members.Voters {
		if !next.Has(id) {
			changed++
		}
	}
	if changed != 1 {
		return 0, fmt.Errorf("%w: exactly one voter may be added or removed at a time, got %d changes", ErrConfigChange, changed)
	}
	last := n.lastIndex()
	index, _, err := n.appendAsLeaderConfig(next)
	if err != nil {
		return 0, err
	}
	for id := range next.Voters {
		if _, ok := n.progress[id]; !ok && id != n.self() {
			n.progress[id] = &progress{next: last + 1, active: true}
		}
	}
	n.broadcastApp()
	return index, nil
}

func (n *Node) appendAsLeaderConfig(next Membership) (uint64, uint64, error) {
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Type: EntryConfig, Data: next.Clone().encode()}
	if err := n.storeEntries([]Entry{e}); err != nil {
		return 0, 0, err
	}
	n.members, n.membersIndex = next.Clone(), e.Index
	if err := n.maybeCommit(); err != nil {
		return 0, 0, err
	}
	return e.Index, e.Term, nil
}

// ReadIndex starts a linearizable read. When it is confirmed (a majority acknowledged this leader after the
// request arrived) a ReadState with the same id appears in Ready; the read is then served from the state
// machine once it has applied ReadState.Index.
func (n *Node) ReadIndex(id uint64) error {
	if n.state != Leader {
		return &NotLeaderError{Leader: n.leader}
	}
	if n.commit < n.noop {
		n.readsWaiting = append(n.readsWaiting, id)
		return nil
	}
	n.startRead(id)
	return nil
}

func (n *Node) startRead(id uint64) {
	n.seq++
	n.readsActive = append(n.readsActive, pendingRead{id: id, index: n.commit, seq: n.seq})
	n.broadcastApp()
	n.advanceReads()
}

func (n *Node) advanceReads() {
	for len(n.readsActive) > 0 {
		r := n.readsActive[0]
		acks := 0
		for _, id := range n.members.IDs() {
			if id == n.self() || n.progress[id] != nil && n.progress[id].ackSeq >= r.seq {
				acks++
			}
		}
		if acks < n.members.Quorum() {
			return
		}
		n.readStates = append(n.readStates, ReadState{ID: r.id, Index: r.index})
		n.readsActive = n.readsActive[1:]
	}
}

func (n *Node) abortReads() {
	for _, id := range n.readsWaiting {
		n.readStates = append(n.readStates, ReadState{ID: id, Err: ErrLeadershipLost})
	}
	for _, r := range n.readsActive {
		n.readStates = append(n.readStates, ReadState{ID: r.id, Err: ErrLeadershipLost})
	}
	n.readsWaiting, n.readsActive = nil, nil
}

// Compact records a snapshot of the state machine as of index (which must be applied) and drops the log up
// to it. data is the serialised state machine at exactly that index.
func (n *Node) Compact(index uint64, data []byte) error {
	if index <= n.snap.Index {
		return nil
	}
	if index > n.applied {
		return fmt.Errorf("raft: compact at %d beyond applied %d: %w", index, n.applied, ErrCorrupt)
	}
	term, _ := n.termAt(index)
	s := Snapshot{Index: index, Term: term, Membership: n.membersAt(index), Data: data}
	if err := n.storage.SaveSnapshot(s, false); err != nil {
		return fmt.Errorf("raft: save snapshot: %w", err)
	}
	n.entries = slices.Clone(n.entries[index-n.snap.Index:])
	n.snap = s
	return nil
}

// ---- role changes ----

func (n *Node) becomeFollower(term, leader uint64) {
	if n.state == Leader {
		n.abortReads()
	}
	if term > n.term {
		n.term, n.vote = term, 0
		if err := n.persistHard(); err != nil {
			n.fail(err)
		}
	}
	n.state, n.leader, n.progress, n.votes = Follower, leader, nil, nil
	n.resetElection()
}

// fail records an unrecoverable storage error; the next Step/Tick reports it.
func (n *Node) fail(err error) { n.failure = err }

func (n *Node) campaign(pre bool) error {
	n.leader = 0
	n.resetElection()
	n.votes = map[uint64]bool{n.self(): true}
	msgType := MsgVote
	var term uint64
	if pre {
		n.state, msgType, term = PreCandidate, MsgPreVote, n.term+1
	} else {
		n.term++
		term = n.term
		n.vote, n.state = n.self(), Candidate
		if err := n.persistHard(); err != nil {
			return err
		}
	}
	if len(n.votes) >= n.members.Quorum() {
		if pre {
			return n.campaign(false)
		}
		return n.becomeLeader()
	}
	for _, id := range n.members.IDs() {
		if id != n.self() {
			n.send(Message{Type: msgType, To: id, Term: term, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
		}
	}
	return nil
}

func (n *Node) becomeLeader() error {
	n.state, n.leader = Leader, n.self()
	n.progress = make(map[uint64]*progress, len(n.members.Voters))
	for _, id := range n.members.IDs() {
		if id != n.self() {
			n.progress[id] = &progress{next: n.lastIndex() + 1, active: true}
		}
	}
	n.electionElapsed, n.heartbeatElapsed = 0, 0
	n.seq = 0
	n.noop = n.lastIndex() + 1
	_, _, err := n.appendAsLeader(Entry{Type: EntryNoop})
	return err
}

// ---- messages ----

// Step feeds one incoming message to the node.
func (n *Node) Step(m Message) error {
	if n.failure != nil {
		return n.failure
	}
	if err := n.step(m); err != nil {
		return err
	}
	return n.failure
}

func (n *Node) step(m Message) error {
	switch {
	case m.Term > n.term:
		switch m.Type {
		case MsgPreVote:
			// A pre-vote never changes our term.
		case MsgPreVoteResp:
			if m.Reject {
				n.becomeFollower(m.Term, 0)
			}
		case MsgVote:
			if n.hearingFromLeader() {
				return nil
			}
			n.becomeFollower(m.Term, 0)
		case MsgApp, MsgSnap:
			n.becomeFollower(m.Term, m.From)
		case MsgVoteResp, MsgAppResp:
			n.becomeFollower(m.Term, 0)
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, Seq: m.Seq})
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		case MsgPreVoteResp, MsgVoteResp, MsgAppResp:
			// Stale answer to something we sent in an earlier term.
		}
		return nil
	}

	switch m.Type {
	case MsgPreVote:
		return n.handlePreVote(m)
	case MsgVote:
		return n.handleVote(m)
	case MsgPreVoteResp:
		return n.handleVoteResp(m, true)
	case MsgVoteResp:
		return n.handleVoteResp(m, false)
	case MsgApp:
		return n.handleApp(m)
	case MsgSnap:
		return n.handleSnap(m)
	case MsgAppResp:
		return n.handleAppResp(m)
	default:
		return nil // unknown message types from a newer peer are ignored
	}
}

func (n *Node) handlePreVote(m Message) error {
	grant := n.members.Has(m.From) && m.Term > n.term && !n.hearingFromLeader() && n.logUpToDate(m.LastLogIndex, m.LastLogTerm)
	resp := Message{Type: MsgPreVoteResp, To: m.From, Reject: !grant}
	if grant {
		resp.Term = m.Term
	}
	n.send(resp)
	return nil
}

func (n *Node) handleVote(m Message) error {
	canVote := n.vote == m.From || (n.vote == 0 && n.leader == 0)
	grant := n.members.Has(m.From) && canVote && n.logUpToDate(m.LastLogIndex, m.LastLogTerm)
	if grant {
		n.vote = m.From
		if err := n.persistHard(); err != nil {
			return err
		}
		n.electionElapsed = 0
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Reject: !grant})
	return nil
}

func (n *Node) handleVoteResp(m Message, pre bool) error {
	if pre && n.state != PreCandidate || !pre && n.state != Candidate {
		return nil
	}
	if !pre && m.Term != n.term || !n.members.Has(m.From) {
		return nil
	}
	n.votes[m.From] = !m.Reject
	granted := 0
	for _, ok := range n.votes {
		if ok {
			granted++
		}
	}
	if granted < n.members.Quorum() {
		return nil
	}
	if pre {
		return n.campaign(false)
	}
	return n.becomeLeader()
}

func (n *Node) handleApp(m Message) error {
	switch n.state {
	case Leader:
		return nil // two leaders in one term cannot happen; ignore rather than guess
	case PreCandidate, Candidate:
		n.becomeFollower(m.Term, m.From)
	case Follower:
	}
	n.leader = m.From
	n.electionElapsed = 0

	prev, prevTerm, ents := m.PrevLogIndex, m.PrevLogTerm, m.Entries
	for i, e := range ents {
		if e.Index != prev+1+uint64(i) || !e.Type.Valid() {
			return nil // malformed: drop
		}
	}
	if prev < n.snap.Index {
		// Our snapshot already covers (committed) entries up to snap.Index.
		skip := n.snap.Index - prev
		if uint64(len(ents)) <= skip {
			n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: n.snap.Index, Seq: m.Seq})
			return nil
		}
		ents, prev, prevTerm = ents[skip:], n.snap.Index, n.snap.Term
	}
	if t, ok := n.termAt(prev); !ok || t != prevTerm {
		hint := n.lastIndex()
		if prev > 0 {
			hint = min(hint, prev-1)
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, HintIndex: hint, Seq: m.Seq})
		return nil
	}

	for i, e := range ents {
		if t, ok := n.termAt(e.Index); ok && t == e.Term {
			continue // already have it
		}
		if e.Index <= n.commit {
			return fmt.Errorf("raft: leader asks to overwrite committed entry %d: %w", e.Index, ErrCorrupt)
		}
		truncated := e.Index <= n.lastIndex()
		if err := n.storeEntries(ents[i:]); err != nil {
			return err
		}
		if truncated || slices.ContainsFunc(ents[i:], func(x Entry) bool { return x.Type == EntryConfig }) {
			n.refreshMembers()
		}
		break
	}
	match := prev + uint64(len(ents))
	n.commit = max(n.commit, min(m.Commit, match))
	n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: match, Seq: m.Seq})
	return nil
}

func (n *Node) handleSnap(m Message) error {
	if n.state != Follower {
		n.becomeFollower(m.Term, m.From)
	}
	n.leader = m.From
	n.electionElapsed = 0
	s := m.Snapshot
	if s == nil || s.Index <= n.commit {
		n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: n.commit, Seq: m.Seq})
		return nil
	}
	if t, ok := n.termAt(s.Index); ok && t == s.Term {
		// We already hold these entries; just learn that they are committed.
		n.commit = s.Index
		n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: s.Index, Seq: m.Seq})
		return nil
	}
	if err := n.storage.SaveSnapshot(*s, true); err != nil {
		return fmt.Errorf("raft: save received snapshot: %w", err)
	}
	n.snap, n.entries = *s, nil
	n.snap.Membership = s.Membership.Clone()
	n.commit, n.applied = s.Index, s.Index
	n.refreshMembers()
	cp := n.snap
	n.pendingSnap = &cp
	n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: s.Index, Seq: m.Seq})
	return nil
}

func (n *Node) handleAppResp(m Message) error {
	if n.state != Leader {
		return nil
	}
	p := n.progress[m.From]
	if p == nil {
		return nil
	}
	p.active = true
	p.ackSeq = max(p.ackSeq, m.Seq)
	if m.Reject {
		if m.HintIndex+1 > p.match {
			p.next = m.HintIndex + 1
		} else {
			p.next = p.match + 1
		}
		n.sendApp(m.From)
		n.advanceReads()
		return nil
	}
	p.match = max(p.match, m.MatchIndex)
	p.next = max(p.next, p.match+1)
	if err := n.maybeCommit(); err != nil {
		return err
	}
	if p.next <= n.lastIndex() {
		n.sendApp(m.From)
	}
	n.advanceReads()
	return nil
}

// ---- leader replication ----

func (n *Node) broadcastApp() {
	for _, id := range n.peerIDs() {
		n.sendApp(id)
	}
}

func (n *Node) sendApp(to uint64) {
	p := n.progress[to]
	if p == nil {
		return
	}
	if p.next <= n.snap.Index {
		// The entries the follower needs are compacted away: send the snapshot, but not on every heartbeat.
		if p.snapSent == 0 || n.ticks-p.snapSent >= n.opts.ElectionTicks {
			p.snapSent = max(n.ticks, 1)
			s := n.snap
			n.send(Message{Type: MsgSnap, To: to, Snapshot: &s, Seq: n.seq})
		}
		return
	}
	prev := p.next - 1
	prevTerm, _ := n.termAt(prev)
	hi := min(n.lastIndex(), prev+uint64(n.opts.MaxEntriesPerMsg))
	var ents []Entry
	if hi > prev {
		ents = slices.Clone(n.entries[prev-n.snap.Index : hi-n.snap.Index])
		p.next = hi + 1 // optimistic: a reject rewinds it
	}
	n.send(Message{Type: MsgApp, To: to, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: ents, Commit: n.commit, Seq: n.seq})
}

// maybeCommit advances the commit index to the highest index stored on a majority, provided that entry is
// from the leader's own term (Raft section 5.4.2).
func (n *Node) maybeCommit() error {
	ids := n.members.IDs()
	if len(ids) == 0 {
		return nil
	}
	matches := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if id == n.self() {
			matches = append(matches, n.lastIndex())
		} else if p := n.progress[id]; p != nil {
			matches = append(matches, p.match)
		} else {
			matches = append(matches, 0)
		}
	}
	slices.SortFunc(matches, func(a, b uint64) int { return cmp.Compare(b, a) })
	q := matches[n.members.Quorum()-1]
	if t, _ := n.termAt(q); q > n.commit && t == n.term {
		n.commit = q
		n.onLeaderCommit()
	}
	return nil
}

func (n *Node) onLeaderCommit() {
	n.broadcastApp()
	if n.membersIndex <= n.commit {
		if !n.isVoter() {
			n.becomeFollower(n.term, 0) // we removed ourselves and the change is now committed
			return
		}
		for _, id := range n.peerIDs() {
			if !n.members.Has(id) {
				n.sendApp(id) // last word, so the removed server learns it is out
				delete(n.progress, id)
			}
		}
	}
	if n.commit >= n.noop && len(n.readsWaiting) > 0 {
		waiting := n.readsWaiting
		n.readsWaiting = nil
		for _, id := range waiting {
			n.startRead(id)
		}
	}
}
