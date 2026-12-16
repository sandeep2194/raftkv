package sim

import (
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
)

type opKind string

const (
	opGet    opKind = "get"
	opPut    opKind = "put"
	opDelete opKind = "delete"
	opCAS    opKind = "cas"
)

type input struct {
	kind   opKind
	key    string
	value  string
	expect *string // cas: nil = key must be absent
}

type output struct {
	found   bool
	value   string
	swapped bool
	unknown bool // the client never learned the result; the write may or may not have happened
}

// register is the sequential specification of one key.
type register struct {
	exists bool
	value  string
}

// kvModel checks each key independently as a register with put, delete, get and compare-and-swap.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(input).key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		parts := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, byKey[k])
		}
		return parts
	},
	Init: func() any { return register{} },
	Step: func(state, in, out any) (bool, any) {
		st, i, o := state.(register), in.(input), out.(output)
		switch i.kind {
		case opGet:
			return o.found == st.exists && (!o.found || o.value == st.value), st
		case opPut:
			return true, register{exists: true, value: i.value}
		case opDelete:
			return o.unknown || o.found == st.exists, register{}
		case opCAS:
			match := (i.expect == nil && !st.exists) || (i.expect != nil && st.exists && st.value == *i.expect)
			if !o.unknown && o.swapped != match {
				return false, st
			}
			if match {
				return true, register{exists: true, value: i.value}
			}
			return true, st
		}
		return false, st
	},
	Equal: func(a, b any) bool { return a.(register) == b.(register) },
}

// checkHistory runs the linearizability checker. An operation whose result the client never learned has
// output.unknown set and returns at the end of time, so the checker may place it anywhere after its call or
// leave its effect to the very end.
func checkHistory(history []porcupine.Operation) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(kvModel, history, 2*time.Minute)
}
