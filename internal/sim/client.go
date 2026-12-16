package sim

import (
	"errors"
	"math"
	"strconv"

	"github.com/anishathalye/porcupine"

	"github.com/sandeep2194/raftkv/internal/kv"
	"github.com/sandeep2194/raftkv/internal/raft"
)

type pendingOp struct {
	in       input
	seq      uint64
	call     int64
	attempts int
	token    int
	done     bool
}

type client struct {
	id       int
	name     string
	seq      uint64
	op       *pendingOp
	script   []input // when scripted, the client runs exactly these operations and stops
	scripted bool
	lastSeen map[string]*string
	hint     uint64
}

func (s *Sim) addClient(id int) *client {
	c := &client{id: id, name: "c" + strconv.Itoa(id), lastSeen: map[string]*string{}}
	s.clients = append(s.clients, c)
	s.at(s.between(1, 50), func() { s.nextOp(c) })
	return c
}

func (s *Sim) key() string { return "k" + strconv.Itoa(s.rng.IntN(s.cfg.Keys)) }

func (s *Sim) nextInput(c *client) (input, bool) {
	if c.scripted {
		if len(c.script) == 0 {
			return input{}, false
		}
		in := c.script[0]
		c.script = c.script[1:]
		return in, true
	}
	if s.final {
		return input{}, false
	}
	key := s.key()
	val := "v" + strconv.Itoa(c.id) + "." + strconv.FormatUint(c.seq+1, 10)
	switch r := s.rng.IntN(100); {
	case r < 40:
		return input{kind: opGet, key: key}, true
	case r < 72:
		return input{kind: opPut, key: key, value: val}, true
	case r < 82:
		return input{kind: opDelete, key: key}, true
	default:
		var exp *string
		switch s.rng.IntN(3) {
		case 0:
			exp = c.lastSeen[key]
		case 1:
			if w, ok := s.lastWrite[key]; ok {
				exp = &w
			}
		}
		return input{kind: opCAS, key: key, value: val, expect: exp}, true
	}
}

func (s *Sim) nextOp(c *client) {
	in, ok := s.nextInput(c)
	if !ok {
		return
	}
	c.seq++
	op := &pendingOp{in: in, seq: c.seq, call: s.now}
	c.op = op
	if in.kind != opGet {
		s.lastWrite[in.key] = in.value
	}
	s.attempt(c, op)
}

func (s *Sim) pickTarget(c *client) uint64 {
	ids := s.ids()
	if c.hint != 0 && s.nodes[c.hint] != nil && s.rng.Float64() < 0.85 {
		return c.hint
	}
	return ids[s.rng.IntN(len(ids))]
}

func (s *Sim) attempt(c *client, op *pendingOp) {
	if op.done {
		return
	}
	op.attempts++
	op.token++
	if op.attempts > maxAttempts {
		s.giveUp(c, op)
		return
	}
	token := op.token
	target := s.pickTarget(c)
	s.at(s.between(1, 4), func() { s.serve(c, op, token, target) })
	s.at(requestTimeout, func() {
		if !op.done && op.token == token {
			s.attempt(c, op)
		}
	})
}

func (s *Sim) serve(c *client, op *pendingOp, token int, target uint64) {
	n := s.nodes[target]
	if n == nil || !n.up {
		return // the request is lost; the timeout retries
	}
	reply := func(res kv.Result, err error) {
		s.at(s.between(1, 4), func() { s.onResponse(c, op, token, res, err) })
	}
	var err error
	switch {
	case op.in.kind == opGet && s.cfg.StaleReads:
		reply(n.rep.Store().Get(op.in.key), nil)
	case op.in.kind == opGet:
		err = n.rep.Read(op.in.key, reply)
	default:
		cmd := kv.Command{Key: op.in.key, Value: op.in.value, Expect: op.in.expect, ClientID: c.name, Seq: op.seq}
		switch op.in.kind {
		case opPut:
			cmd.Op = kv.OpPut
		case opDelete:
			cmd.Op = kv.OpDelete
		case opCAS:
			cmd.Op = kv.OpCAS
		case opGet:
		}
		err = n.rep.Submit(cmd, reply)
	}
	if err != nil {
		s.violate("node %d: %v", target, err)
		n.up = false
	}
}

func (s *Sim) onResponse(c *client, op *pendingOp, token int, res kv.Result, err error) {
	if op.done {
		return
	}
	if err == nil {
		if res.Stale {
			return // a late duplicate of an older request; the client moved on
		}
		s.complete(c, op, output{found: res.Found, value: res.Value, swapped: res.Swapped})
		return
	}
	var nl *raft.NotLeaderError
	if errors.As(err, &nl) && token == op.token {
		c.hint = nl.Leader
	}
	s.at(s.between(5, 40), func() {
		if !op.done && op.token == token {
			s.attempt(c, op)
		}
	})
}

func (s *Sim) complete(c *client, op *pendingOp, out output) {
	op.done = true
	if op.in.kind == opGet || op.in.kind == opCAS {
		if out.found {
			v := out.value
			c.lastSeen[op.in.key] = &v
		} else {
			c.lastSeen[op.in.key] = nil
		}
	}
	s.history = append(s.history, porcupine.Operation{ClientId: c.id, Input: op.in, Call: op.call, Output: out, Return: s.now})
	s.rep.Completed++
	s.at(s.between(1, 60), func() { s.nextOp(c) })
}

// giveUp ends an operation the client could not complete. A read has no effect and is dropped; a write may
// still take effect at any later time, so it goes into the history as never returning.
func (s *Sim) giveUp(c *client, op *pendingOp) {
	op.done = true
	if op.in.kind != opGet {
		s.history = append(s.history, porcupine.Operation{ClientId: c.id, Input: op.in, Call: op.call, Output: output{unknown: true}, Return: math.MaxInt64 / 2})
		s.rep.Indeterminate++
	}
	s.at(s.between(1, 60), func() { s.nextOp(c) })
}

// startFinalProbe runs one scripted client after the network healed: its writes and reads must succeed.
func (s *Sim) startFinalProbe() {
	c := &client{id: 1000, name: "probe", scripted: true, lastSeen: map[string]*string{}}
	c.script = []input{{kind: opPut, key: "probe", value: "alive"}, {kind: opGet, key: "probe"}}
	s.clients = append(s.clients, c)
	s.at(1, func() { s.nextOp(c) })
	s.at(s.cfg.Drain-1000, func() {
		if c.op == nil || !c.op.done || len(c.script) > 0 {
			s.violate("liveness: the final write and read did not complete after the network healed")
		}
	})
}
