// Package linz checks client histories of the key-value store for
// linearizability with Porcupine (Anish Athalye, github.com/anishathalye/porcupine;
// the algorithm is Wing and Gong's, with Lowe's optimisations).
//
// A history is a list of operations, each with the time its client first sent
// it (Call), the time the client first got an answer (Return), the input and
// the output. Retries are part of one operation, not several. The checker asks:
// is there an order of the operations, consistent with real time (an operation
// that returned before another was called comes first), in which every
// operation behaves as the sequential KV specification says?
package linz

import (
	"fmt"
	"sort"

	"github.com/anishathalye/porcupine"
)

type Kind uint8

const (
	Get Kind = iota
	Put
	Append
	CAS
)

func (k Kind) String() string { return [...]string{"Get", "Put", "Append", "CAS"}[k] }

// Result is the outcome class of an operation.
type Result uint8

const (
	OK Result = iota
	NoKey
	CASFailed
)

func (r Result) String() string { return [...]string{"OK", "NO_KEY", "CAS_FAILED"}[r] }

type Input struct {
	Kind   Kind
	Key    string
	Value  string // Put/Append: the value; CAS: the new value
	Expect string // CAS only
	Create bool   // CAS only: create the key if it is missing
}

type Output struct {
	Value  string // Get only
	Found  bool   // Get only
	Result Result
}

// state of one key (the model is partitioned by key): Exists distinguishes a
// missing key from a key holding the empty string.
type state struct {
	Value  string
	Exists bool
}

// Model is the sequential specification (SPEC 5.7 and D10). Porcupine checks
// each key independently (Partition): a history is linearizable iff every
// per-key sub-history is (Horn and Kroening 2015, P-compositionality; keys
// are independent registers, so the property is local to the key).
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		by := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(Input).Key
			by[k] = append(by[k], op)
		}
		keys := make([]string, 0, len(by))
		for k := range by {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, by[k])
		}
		return out
	},
	Init: func() any { return state{} },
	Step: func(s, in, out any) (bool, any) {
		st, i, o := s.(state), in.(Input), out.(Output)
		switch i.Kind {
		case Get:
			return o.Result == OK && o.Found == st.Exists && o.Value == st.Value, st
		case Put:
			return o.Result == OK, state{i.Value, true}
		case Append:
			return o.Result == OK, state{st.Value + i.Value, true}
		case CAS:
			switch {
			case !st.Exists && !i.Create:
				return o.Result == NoKey, st
			case st.Exists && st.Value != i.Expect:
				return o.Result == CASFailed, st
			}
			return o.Result == OK, state{i.Value, true}
		}
		return false, st
	},
	Equal: func(a, b any) bool { return a.(state) == b.(state) },
	DescribeOperation: func(in, out any) string {
		i, o := in.(Input), out.(Output)
		switch i.Kind {
		case Get:
			if !o.Found {
				return fmt.Sprintf("Get(%s) -> (missing)", i.Key)
			}
			return fmt.Sprintf("Get(%s) -> %q", i.Key, o.Value)
		case Put:
			return fmt.Sprintf("Put(%s, %q)", i.Key, i.Value)
		case Append:
			return fmt.Sprintf("Append(%s, %q)", i.Key, i.Value)
		}
		return fmt.Sprintf("CAS(%s, expect %q, new %q, create=%v) -> %s", i.Key, i.Expect, i.Value, i.Create, o.Result)
	},
	DescribeState: func(s any) string {
		st := s.(state)
		if !st.Exists {
			return "(missing)"
		}
		return fmt.Sprintf("%q", st.Value)
	},
}
