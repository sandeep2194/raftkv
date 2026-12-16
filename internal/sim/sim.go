// Package sim is a deterministic simulation of a raftkv cluster: virtual time, a lossy network with
// partitions, delays, reordering and duplication, node crashes and restarts, membership changes, and
// clients whose operations are recorded as a history for a linearizability checker. Everything is driven by
// one seeded random number generator on a single goroutine, so a failing seed replays exactly.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strconv"

	"github.com/anishathalye/porcupine"

	"github.com/sandeep2194/raftkv/internal/kv"
	"github.com/sandeep2194/raftkv/internal/raft"
	"github.com/sandeep2194/raftkv/internal/replica"
)

// Config describes one simulated run. Times are virtual milliseconds.
type Config struct {
	Seed     uint64
	Nodes    int   // initial cluster size
	Clients  int   // concurrent clients
	Keys     int   // size of the key space (small, so operations collide)
	Duration int64 // how long faults and workload run
	Drain    int64 // quiet time after the faults stop, with everything healed

	DropRate float64 // probability a message is lost
	DupRate  float64 // probability a message is delivered twice
	MinDelay int64
	MaxDelay int64

	Partitions bool // random partitions, including one-way and leader-isolating ones
	Crashes    bool // random crash and restart (storage survives)
	Membership bool // random single-server adds and removes

	MaxSkew int64 // each node's tick is 10ms plus a fixed random 0..MaxSkew ms: clocks that run at different speeds (default 2)

	SnapshotEvery uint64 // log compaction threshold in entries (0 = never)
	StaleReads    bool   // fault injection: serve reads from a random node's local state (a deliberate bug)
}

func (c *Config) defaults() {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.Clients == 0 {
		c.Clients = 4
	}
	if c.Keys == 0 {
		c.Keys = 3
	}
	if c.Duration == 0 {
		c.Duration = 20_000
	}
	if c.Drain == 0 {
		c.Drain = 8_000
	}
	if c.MinDelay == 0 {
		c.MinDelay = 1
	}
	if c.MaxSkew == 0 {
		c.MaxSkew = 2
	}
	if c.MaxDelay == 0 {
		c.MaxDelay = 25
	}
}

const (
	tickMillis      = 10
	electionTicks   = 10
	heartbeatTicks  = 2
	requestTimeout  = 400
	maxAttempts     = 25
	maxViolationLog = 10
)

// Report is the outcome of a run.
type Report struct {
	Seed          uint64
	History       []porcupine.Operation
	Completed     int // operations that returned a result
	Indeterminate int // writes whose outcome the client never learned
	Violations    []string
	Linearizable  porcupine.CheckResult
	Trace         uint64 // hash of the history and of every committed entry: equal seeds give equal traces
	Elections     int
	MessagesSent  int
	MessagesLost  int
	Snapshots     int // snapshots installed on followers
	MaxTerm       uint64
	Members       int // voters in the final configuration
}

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

type simNode struct {
	id        uint64
	storage   *raft.MemStorage
	rep       *replica.Replica
	up        bool
	gen       int
	skew      int64
	bootstrap *raft.Membership
	checked   uint64 // committed entries up to here were compared against the other nodes
}

type entryKey struct {
	term uint64
	typ  raft.EntryType
	data string
}

// Sim is one simulated cluster.
type Sim struct {
	cfg Config
	rng *rand.Rand
	now int64
	seq uint64
	ev  eventHeap

	nodes   map[uint64]*simNode
	nextID  uint64
	blocked map[[2]uint64]bool
	dropOn  bool

	committed map[uint64]entryKey
	leaders   map[uint64]uint64
	wasLeader map[uint64]bool

	clients    []*client
	history    []porcupine.Operation
	lastWrite  map[string]string
	memberBusy bool
	final      bool

	rep  Report
	hash uint64
}

func (s *Sim) violate(format string, args ...any) {
	if len(s.rep.Violations) < maxViolationLog {
		s.rep.Violations = append(s.rep.Violations, fmt.Sprintf("t=%dms: ", s.now)+fmt.Sprintf(format, args...))
	}
}

func (s *Sim) at(delay int64, fn func()) {
	s.seq++
	heap.Push(&s.ev, event{at: s.now + delay, seq: s.seq, fn: fn})
}

func (s *Sim) between(lo, hi int64) int64 { return lo + s.rng.Int64N(hi-lo+1) }

func (s *Sim) mix(vals ...uint64) {
	h := fnv.New64a()
	var b [8]byte
	for _, v := range append([]uint64{s.hash}, vals...) {
		for i := range b {
			b[i] = byte(v >> (8 * i))
		}
		_, _ = h.Write(b[:]) // hash.Hash.Write never fails
	}
	s.hash = h.Sum64()
}

func (s *Sim) ids() []uint64 {
	ids := make([]uint64, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Run executes a whole simulation and checks it.
func Run(cfg Config) Report {
	cfg.defaults()
	s := &Sim{
		cfg: cfg, rng: rand.New(rand.NewPCG(cfg.Seed, 0x5eed)),
		nodes: map[uint64]*simNode{}, blocked: map[[2]uint64]bool{}, dropOn: true,
		committed: map[uint64]entryKey{}, leaders: map[uint64]uint64{}, wasLeader: map[uint64]bool{},
		lastWrite: map[string]string{},
	}
	s.rep.Seed = cfg.Seed

	boot := raft.Membership{Voters: map[uint64]string{}}
	for i := 1; i <= cfg.Nodes; i++ {
		boot.Voters[uint64(i)] = strconv.Itoa(i)
	}
	s.nextID = uint64(cfg.Nodes) + 1
	for _, id := range boot.IDs() {
		b := boot.Clone()
		s.nodes[id] = &simNode{id: id, storage: raft.NewMemStorage(), skew: s.rng.Int64N(cfg.MaxSkew + 1), bootstrap: &b}
		s.startNode(id)
	}
	for i := 0; i < cfg.Clients; i++ {
		s.addClient(i + 1)
	}
	if cfg.Partitions || cfg.Crashes || cfg.Membership {
		s.at(s.between(300, 1000), s.nemesis)
	}

	s.runUntil(cfg.Duration)
	s.heal()
	s.runUntil(cfg.Duration + cfg.Drain)
	s.startFinalProbe()
	s.runUntil(cfg.Duration + 2*cfg.Drain)
	s.finish()
	return s.rep
}

func (s *Sim) runUntil(t int64) {
	for len(s.ev) > 0 && s.ev[0].at <= t {
		e := heap.Pop(&s.ev).(event)
		s.now = e.at
		e.fn()
		s.checkInvariants()
	}
	s.now = max(s.now, t)
}

// ---- nodes and network ----

func (s *Sim) startNode(id uint64) {
	n := s.nodes[id]
	n.gen++
	node, err := raft.New(raft.Options{
		ID: id, Addr: strconv.FormatUint(id, 10), Storage: n.storage, Bootstrap: n.bootstrap,
		ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		Rand: rand.New(rand.NewPCG(s.cfg.Seed, id<<20|uint64(n.gen))),
	})
	if err != nil {
		s.violate("node %d failed to start: %v", id, err)
		return
	}
	n.bootstrap = nil
	rep, err := replica.New(replica.Options{Node: node, Store: kv.New(), Send: s.sendAll, SnapshotEvery: s.cfg.SnapshotEvery})
	if err != nil {
		s.violate("node %d failed to start: %v", id, err)
		return
	}
	n.rep, n.up = rep, true
	n.checked = n.storage.SnapshotIndex()
	gen := n.gen
	var tick func()
	tick = func() {
		if !n.up || n.gen != gen {
			return
		}
		if err := n.rep.Tick(); err != nil {
			s.violate("node %d: %v", id, err)
			n.up = false
			return
		}
		s.at(tickMillis+n.skew, tick)
	}
	s.at(tickMillis+n.skew, tick)
}

func (s *Sim) crash(id uint64) {
	n := s.nodes[id]
	if n == nil || !n.up {
		return
	}
	n.up, n.rep = false, nil
	n.gen++
	delete(s.wasLeader, id)
}

func (s *Sim) sendAll(ms []raft.Message) {
	for _, m := range ms {
		s.rep.MessagesSent++
		if s.blocked[[2]uint64{m.From, m.To}] || (s.dropOn && s.rng.Float64() < s.cfg.DropRate) {
			s.rep.MessagesLost++
			continue
		}
		s.deliver(m)
		if s.dropOn && s.rng.Float64() < s.cfg.DupRate {
			s.deliver(m)
		}
	}
}

func (s *Sim) deliver(m raft.Message) {
	s.at(s.between(s.cfg.MinDelay, s.cfg.MaxDelay), func() {
		n := s.nodes[m.To]
		if n == nil || !n.up || s.blocked[[2]uint64{m.From, m.To}] {
			return
		}
		if m.Type == raft.MsgSnap {
			s.rep.Snapshots++
		}
		if err := n.rep.Step(m); err != nil {
			s.violate("node %d: %v", m.To, err)
			n.up = false
		}
	})
}

func (s *Sim) heal() {
	clear(s.blocked)
	s.dropOn = false
	s.final = true
	for _, id := range s.ids() {
		if !s.nodes[id].up {
			s.startNode(id)
		}
	}
}

// ---- invariants ----

func (s *Sim) checkInvariants() {
	for _, id := range s.ids() {
		n := s.nodes[id]
		if !n.up {
			continue
		}
		st := n.rep.Status()
		s.rep.MaxTerm = max(s.rep.MaxTerm, st.Term)
		if st.State == raft.Leader {
			if prev, ok := s.leaders[st.Term]; ok && prev != id {
				s.violate("election safety: nodes %d and %d both lead term %d", prev, id, st.Term)
			}
			s.leaders[st.Term] = id
			if !s.wasLeader[id] {
				s.rep.Elections++
			}
		}
		s.wasLeader[id] = st.State == raft.Leader
		s.checkCommitted(n, st)
	}
}

// checkCommitted is state machine safety: every node must hold the identical entry at every committed index.
func (s *Sim) checkCommitted(n *simNode, st raft.Status) {
	n.checked = max(n.checked, n.storage.SnapshotIndex())
	for idx := n.checked + 1; idx <= st.Commit; idx++ {
		e, ok := n.storage.EntryAt(idx)
		if !ok {
			s.violate("node %d: committed entry %d is missing from its log", n.id, idx)
			break
		}
		key := entryKey{e.Term, e.Type, string(e.Data)}
		if prev, seen := s.committed[idx]; seen {
			if prev != key {
				s.violate("state machine safety: node %d committed a different entry at index %d (term %d vs %d)", n.id, idx, e.Term, prev.term)
			}
		} else {
			s.committed[idx] = key
			s.mix(idx, e.Term, uint64(len(e.Data)))
		}
		n.checked = idx
	}
}

// finish runs the end-of-run checks and the linearizability check.
func (s *Sim) finish() {
	s.checkConvergence()
	for _, c := range s.clients {
		if c.op != nil && !c.op.done {
			s.giveUp(c, c.op)
		}
	}
	s.rep.History = s.history
	s.rep.Linearizable = checkHistory(s.history)
	if s.rep.Linearizable == porcupine.Illegal {
		s.violate("history is not linearizable")
	}
	for _, op := range s.history {
		out := op.Output.(output)
		s.mix(uint64(op.Call), uint64(op.Return), uint64(op.ClientId), boolBits(out.found, out.swapped, out.unknown), uint64(len(out.value)))
	}
	s.rep.Trace = s.hash
}

func boolBits(bs ...bool) uint64 {
	var v uint64
	for i, b := range bs {
		if b {
			v |= 1 << i
		}
	}
	return v
}

// checkConvergence is liveness: after the faults stop the cluster must elect a leader and all live voters
// must hold identical state.
func (s *Sim) checkConvergence() {
	var leader *simNode
	for _, id := range s.ids() {
		if n := s.nodes[id]; n.up && n.rep.Status().State == raft.Leader {
			if leader == nil || n.rep.Status().Term > leader.rep.Status().Term {
				leader = n
			}
		}
	}
	if leader == nil {
		s.violate("liveness: no leader %dms after the network healed", s.cfg.Drain*2)
		return
	}
	members := leader.rep.Status().Membership
	s.rep.Members = len(members.Voters)
	var want []byte
	for _, id := range members.IDs() {
		n := s.nodes[id]
		if n == nil || !n.up {
			s.violate("liveness: voter %d is not running", id)
			continue
		}
		snap, err := n.rep.Store().Snapshot()
		if err != nil {
			s.violate("node %d snapshot: %v", id, err)
			continue
		}
		if want == nil {
			want = snap
		} else if string(want) != string(snap) {
			s.violate("convergence: node %d state differs from the others after healing", id)
		}
	}
}
