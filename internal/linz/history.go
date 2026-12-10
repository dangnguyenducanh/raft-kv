package linz

import (
	"encoding/json"
	"os"

	"github.com/anishathalye/porcupine"
)

// Record is one operation in a form that survives a JSON round trip, for the
// history dump of a failing run.
type Record struct {
	Client int    `json:"client"`
	Call   int64  `json:"call_ns"`
	Return int64  `json:"return_ns"`
	In     Input  `json:"in"`
	Out    Output `json:"out"`
}

func ToRecords(h []porcupine.Operation) []Record {
	out := make([]Record, len(h))
	for i, op := range h {
		out[i] = Record{op.ClientId, op.Call, op.Return, op.Input.(Input), op.Output.(Output)}
	}
	return out
}

func FromRecords(rs []Record) []porcupine.Operation {
	out := make([]porcupine.Operation, len(rs))
	for i, r := range rs {
		out[i] = porcupine.Operation{ClientId: r.Client, Input: r.In, Call: r.Call, Output: r.Out, Return: r.Return}
	}
	return out
}

func WriteJSON(path string, h []porcupine.Operation) error {
	b, err := json.MarshalIndent(ToRecords(h), "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func ReadJSON(path string) ([]porcupine.Operation, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rs []Record
	if err := json.Unmarshal(b, &rs); err != nil {
		return nil, err
	}
	return FromRecords(rs), nil
}
