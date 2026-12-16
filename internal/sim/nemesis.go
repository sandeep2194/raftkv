package sim

import (
	"strconv"

	"github.com/sandeep2194/raftkv/internal/raft"
)

// nemesis injects one fault and schedules the next.
func (s *Sim) nemesis() {
	if s.final {
		return
	}
	var actions []func()
	if s.cfg.Partitions {
		actions = append(actions, s.partitionRandom, s.partitionLeader, s.partitionOneWay, s.healPartition)
	}
	if s.cfg.Crashes {
		actions = append(actions, s.crashRandom, s.crashLeader, s.restartSome)
	}
	if s.cfg.Membership {
		actions = append(actions, s.changeMembership)
	}
	actions[s.rng.IntN(len(actions))]()
	s.at(s.between(150, 1200), s.nemesis)
}

func (s *Sim) block(a, b uint64) { s.blocked[[2]uint64{a, b}] = true }

func (s *Sim) leaderID() uint64 {
	var best, bestTerm uint64
	for _, id := range s.ids() {
		if n := s.nodes[id]; n.up {
			if st := n.rep.Status(); st.State == raft.Leader && st.Term >= bestTerm {
				best, bestTerm = id, st.Term
			}
		}
	}
	return best
}

func (s *Sim) partitionRandom() {
	clear(s.blocked)
	ids := s.ids()
	s.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	cut := 1 + s.rng.IntN(len(ids)-1)
	for _, a := range ids[:cut] {
		for _, b := range ids[cut:] {
			s.block(a, b)
			s.block(b, a)
		}
	}
}

func (s *Sim) partitionLeader() {
	clear(s.blocked)
	l := s.leaderID()
	if l == 0 {
		return
	}
	for _, id := range s.ids() {
		if id != l {
			s.block(l, id)
			s.block(id, l)
		}
	}
}

// partitionOneWay cuts traffic in one direction only: a node that can hear but not be heard, or the reverse.
func (s *Sim) partitionOneWay() {
	ids := s.ids()
	a, b := ids[s.rng.IntN(len(ids))], ids[s.rng.IntN(len(ids))]
	if a != b {
		s.block(a, b)
	}
}

func (s *Sim) healPartition() { clear(s.blocked) }

func (s *Sim) crashRandom() {
	ids := s.ids()
	s.crashAndRestart(ids[s.rng.IntN(len(ids))])
}

func (s *Sim) crashLeader() {
	if l := s.leaderID(); l != 0 {
		s.crashAndRestart(l)
	}
}

func (s *Sim) crashAndRestart(id uint64) {
	s.crash(id)
	s.at(s.between(50, 2500), func() {
		if n := s.nodes[id]; n != nil && !n.up {
			s.startNode(id)
		}
	})
}

func (s *Sim) restartSome() {
	for _, id := range s.ids() {
		if n := s.nodes[id]; !n.up && s.rng.IntN(2) == 0 {
			s.startNode(id)
		}
	}
}

// changeMembership asks the leader to add a brand-new server or remove a member, one at a time and never
// below three voters.
func (s *Sim) changeMembership() {
	if s.memberBusy {
		return
	}
	l := s.leaderID()
	if l == 0 {
		return
	}
	cur := s.nodes[l].rep.Status().Membership
	next := cur.Clone()
	var joined uint64
	if len(cur.Voters) <= 3 || (len(cur.Voters) < 5 && s.rng.IntN(2) == 0) {
		joined = s.nextID
		s.nextID++
		next.Voters[joined] = strconv.FormatUint(joined, 10)
	} else {
		ids := cur.IDs()
		delete(next.Voters, ids[s.rng.IntN(len(ids))])
	}
	if joined != 0 {
		s.nodes[joined] = &simNode{id: joined, storage: raft.NewMemStorage(), skew: s.rng.Int64N(s.cfg.MaxSkew + 1)}
		s.startNode(joined)
	}
	s.memberBusy = true
	err := s.nodes[l].rep.ChangeMembership(next, func(error) { s.memberBusy = false })
	if err != nil {
		s.violate("membership change on node %d: %v", l, err)
	}
	// A change dropped by a leadership change still calls back (as an error), but do not stay busy forever.
	s.at(3000, func() { s.memberBusy = false })
}
