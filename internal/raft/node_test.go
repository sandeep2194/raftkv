package raft

import (
	"errors"
	"slices"
	"testing"
)

// harness routes messages between nodes synchronously; tests drive time by ticking chosen nodes.
type harness struct {
	t       *testing.T
	nodes   map[uint64]*Node
	applied map[uint64][]Entry
	reads   map[uint64][]ReadState
	cut     map[uint64]bool // nodes whose traffic is dropped, both ways
	after   func()          // called after every delivered message
}

func newHarness(t *testing.T, n int) *harness {
	t.Helper()
	h := &harness{t: t, nodes: map[uint64]*Node{}, applied: map[uint64][]Entry{}, reads: map[uint64][]ReadState{}, cut: map[uint64]bool{}}
	boot := Membership{Voters: map[uint64]string{}}
	for id := uint64(1); id <= uint64(n); id++ {
		boot.Voters[id] = "addr"
	}
	for id := uint64(1); id <= uint64(n); id++ {
		node, err := New(Options{ID: id, Storage: NewMemStorage(), Bootstrap: &boot})
		if err != nil {
			t.Fatal(err)
		}
		h.nodes[id] = node
	}
	return h
}

func (h *harness) flush() {
	h.t.Helper()
	for round := 0; round < 1000; round++ {
		moved := false
		for id := uint64(1); id <= uint64(len(h.nodes)); id++ {
			rd := h.nodes[id].Ready()
			h.applied[id] = append(h.applied[id], rd.CommittedEntries...)
			h.reads[id] = append(h.reads[id], rd.ReadStates...)
			moved = moved || len(rd.Messages) > 0 || len(rd.CommittedEntries) > 0 || len(rd.ReadStates) > 0
			for _, m := range rd.Messages {
				if h.cut[m.From] || h.cut[m.To] {
					continue
				}
				if err := h.nodes[m.To].Step(m); err != nil {
					h.t.Fatalf("step on node %d: %v", m.To, err)
				}
				if h.after != nil {
					h.after()
				}
			}
		}
		if !moved {
			return
		}
	}
	h.t.Fatal("messages never settled")
}

func (h *harness) tick(id uint64, n int) {
	h.t.Helper()
	for i := 0; i < n; i++ {
		if err := h.nodes[id].Tick(); err != nil {
			h.t.Fatal(err)
		}
		h.flush()
	}
}

// elect makes node id win by letting only its clock run.
func (h *harness) elect(id uint64) {
	h.t.Helper()
	h.tick(id, 25)
	if h.nodes[id].Status().State != Leader {
		h.t.Fatalf("node %d did not become leader: %+v", id, h.nodes[id].Status())
	}
	h.tick(id, 5) // heartbeats carry the commit index to followers
}

func TestElectionAndReplication(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	for id, n := range h.nodes {
		if st := n.Status(); st.Leader != 1 || st.Term < 2 {
			t.Fatalf("node %d disagrees about the leader: %+v", id, st)
		}
	}
	idx, term, err := h.nodes[1].Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	h.flush()
	h.tick(1, 3)
	for id := range h.nodes {
		last := h.applied[id][len(h.applied[id])-1]
		if last.Index != idx || last.Term != term || string(last.Data) != "x" {
			t.Errorf("node %d applied %+v, want the proposed entry at %d", id, last, idx)
		}
	}
}

func TestFollowerRefusesProposalAndNamesLeader(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	_, _, err := h.nodes[2].Propose([]byte("x"))
	var nl *NotLeaderError
	if !errors.As(err, &nl) || nl.Leader != 1 {
		t.Fatalf("got %v, want NotLeaderError naming node 1", err)
	}
}

func TestLeaderStickinessBlocksDisruptiveCandidate(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	// Node 3 loses contact with the leader and runs its clock: pre-votes must not unseat a healthy leader.
	h.cut[3] = true
	h.tick(3, 40)
	h.cut[3] = false
	termBefore := h.nodes[1].Status().Term
	h.tick(3, 3)
	if st := h.nodes[1].Status(); st.State != Leader || st.Term != termBefore {
		t.Fatalf("leader was disturbed: %+v (term was %d)", st, termBefore)
	}
	if st := h.nodes[3].Status(); st.Term != termBefore {
		t.Fatalf("an isolated node inflated its term to %d", st.Term)
	}
}

func TestReadIndexNeedsQuorum(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	if err := h.nodes[1].ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	h.flush()
	if len(h.reads[1]) != 1 || h.reads[1][0].ID != 7 || h.reads[1][0].Err != nil {
		t.Fatalf("read not confirmed with a healthy quorum: %+v", h.reads[1])
	}
	h.cut[2], h.cut[3] = true, true
	if err := h.nodes[1].ReadIndex(8); err != nil {
		t.Fatal(err)
	}
	h.flush()
	if len(h.reads[1]) != 1 {
		t.Fatalf("read was confirmed without a quorum: %+v", h.reads[1])
	}
	h.tick(1, 25) // the isolated leader gives up, which fails the pending read
	if len(h.reads[1]) != 2 || !errors.Is(h.reads[1][1].Err, ErrLeadershipLost) {
		t.Fatalf("pending read was not failed on step-down: %+v", h.reads[1])
	}
}

func TestMembershipChangeRules(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	cur := h.nodes[1].Status().Membership

	two := cur.Clone()
	two.Voters[4], two.Voters[5] = "a", "b"
	if _, err := h.nodes[1].ProposeMembership(two); !errors.Is(err, ErrConfigChange) {
		t.Fatalf("adding two servers at once: got %v, want ErrConfigChange", err)
	}
	one := cur.Clone()
	one.Voters[4] = "a"
	if _, err := h.nodes[1].ProposeMembership(one); err != nil {
		t.Fatal(err)
	}
	another := one.Clone()
	another.Voters[5] = "b"
	if _, err := h.nodes[1].ProposeMembership(another); !errors.Is(err, ErrConfigChange) {
		t.Fatalf("second change before the first committed: got %v, want ErrConfigChange", err)
	}
	if got := h.nodes[1].Status().Membership; !got.Has(4) {
		t.Fatalf("a membership entry takes effect when appended, got %v", got.IDs())
	}
}

func TestRestartKeepsTermVoteAndLog(t *testing.T) {
	st := NewMemStorage()
	boot := Membership{Voters: map[uint64]string{1: "a"}}
	n, err := New(Options{ID: 1, Storage: st, Bootstrap: &boot})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25 && n.Status().State != Leader; i++ {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := n.Propose([]byte("keep")); err != nil {
		t.Fatal(err)
	}
	before := n.Status()
	n2, err := New(Options{ID: 1, Storage: st})
	if err != nil {
		t.Fatal(err)
	}
	after := n2.Status()
	if after.Term != before.Term || after.LastIndex != before.LastIndex || after.State != Follower {
		t.Fatalf("restart lost state: before %+v after %+v", before, after)
	}
	if !slices.Equal(after.Membership.IDs(), []uint64{1}) {
		t.Fatalf("membership not recovered from the log: %v", after.Membership.IDs())
	}
}

func TestCompactionAndSnapshotCatchUp(t *testing.T) {
	h := newHarness(t, 3)
	h.elect(1)
	h.cut[3] = true
	for i := 0; i < 5; i++ {
		if _, _, err := h.nodes[1].Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		h.flush()
	}
	h.tick(1, 3)
	applied := h.nodes[1].Status().Applied
	if err := h.nodes[1].Compact(applied, []byte("state")); err != nil {
		t.Fatal(err)
	}
	h.cut[3] = false
	h.tick(1, 25)
	st := h.nodes[3].Status()
	if st.SnapIndex != applied || st.Commit < applied {
		t.Fatalf("lagging node did not catch up through a snapshot: %+v", st)
	}
	if string(h.nodes[3].Snapshot().Data) != "state" {
		t.Fatal("snapshot payload was not delivered")
	}
}

// TestOldTermEntryIsNotCommittedByCounting is Figure 8 of the Raft paper. A new leader finds an entry from an
// earlier term on its own log, replicates it to a majority, and must still not call it committed: a different
// leader could overwrite it. Only an entry of the leader's own term (its no-op) commits it, and the older entry
// with it. Replicating one entry per message makes the intermediate state observable.
func TestOldTermEntryIsNotCommittedByCounting(t *testing.T) {
	boot := Membership{Voters: map[uint64]string{1: "a", 2: "a", 3: "a"}}
	config := Entry{Index: 1, Term: 1, Type: EntryConfig, Data: boot.encode()}
	older := Entry{Index: 2, Term: 2, Type: EntryCommand, Data: []byte("from-term-2")}

	h := &harness{t: t, nodes: map[uint64]*Node{}, applied: map[uint64][]Entry{}, reads: map[uint64][]ReadState{}, cut: map[uint64]bool{3: true}}
	for id := uint64(1); id <= 3; id++ {
		st := NewMemStorage()
		log := []Entry{config}
		if id == 1 {
			log = append(log, older) // only node 1 has the term-2 entry
		}
		if err := st.SaveHardState(HardState{Term: 3}); err != nil {
			t.Fatal(err)
		}
		if err := st.Append(log); err != nil {
			t.Fatal(err)
		}
		n, err := New(Options{ID: id, Storage: st, MaxEntriesPerMsg: 1})
		if err != nil {
			t.Fatal(err)
		}
		h.nodes[id] = n
	}
	h.after = func() {
		if c := h.nodes[1].Status().Commit; c == 2 {
			t.Fatalf("an entry of term 2 was committed by a term-4 leader just because a majority stores it (commit=%d)", c)
		}
	}
	h.tick(1, 25)
	if st := h.nodes[1].Status(); st.State != Leader || st.Term != 4 {
		t.Fatalf("node 1 should lead term 4: %+v", st)
	}
	h.tick(1, 5)
	if c := h.nodes[1].Status().Commit; c != 3 {
		t.Fatalf("the leader's own no-op should commit the older entry along with it: commit=%d", c)
	}
}

// TestVoteSurvivesRestart: a server that voted in a term and then restarted must not vote again in that term,
// or two candidates could both win it.
func TestVoteSurvivesRestart(t *testing.T) {
	st := NewMemStorage()
	boot := Membership{Voters: map[uint64]string{1: "a", 2: "a", 3: "a"}}
	n, err := New(Options{ID: 1, Storage: st, Bootstrap: &boot})
	if err != nil {
		t.Fatal(err)
	}
	ask := func(node *Node, from uint64) Message {
		t.Helper()
		if err := node.Step(Message{Type: MsgVote, From: from, To: 1, Term: 5, LastLogIndex: 1, LastLogTerm: 1}); err != nil {
			t.Fatal(err)
		}
		rd := node.Ready()
		if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp {
			t.Fatalf("expected one vote response, got %+v", rd.Messages)
		}
		return rd.Messages[0]
	}
	if resp := ask(n, 2); resp.Reject {
		t.Fatal("the first candidate of the term should get the vote")
	}
	restarted, err := New(Options{ID: 1, Storage: st})
	if err != nil {
		t.Fatal(err)
	}
	if resp := ask(restarted, 3); !resp.Reject {
		t.Fatal("a second vote in the same term after a restart: the first vote was not persisted")
	}
	if resp := ask(restarted, 2); resp.Reject {
		t.Fatal("repeating the vote for the same candidate is allowed")
	}
}
