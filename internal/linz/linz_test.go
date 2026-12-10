package linz

import (
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func op(client int, call, ret int64, in Input, out Output) porcupine.Operation {
	return porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret}
}

func put(k, v string) Input { return Input{Kind: Put, Key: k, Value: v} }
func app(k, v string) Input { return Input{Kind: Append, Key: k, Value: v} }
func get(k string) Input    { return Input{Kind: Get, Key: k} }
func val(v string) Output   { return Output{Value: v, Found: true} }
func missing() Output       { return Output{} }
func res(r Result) Output   { return Output{Result: r} }
func check(h []porcupine.Operation) Verdict {
	v, _ := Check(h, 10*time.Second)
	return v
}

// The checker must be able to say no. Each of these histories breaks one rule.
func TestModelRejectsWhatItMustReject(t *testing.T) {
	cases := []struct {
		name string
		h    []porcupine.Operation
		want Verdict
	}{
		{"sequential put then get", []porcupine.Operation{
			op(0, 1, 2, put("k", "a"), res(OK)), op(1, 3, 4, get("k"), val("a"))}, Ok},
		{"get of a never-written key is missing", []porcupine.Operation{
			op(0, 1, 2, get("k"), missing())}, Ok},
		{"stale read after an acknowledged put", []porcupine.Operation{
			op(0, 1, 2, put("k", "a"), res(OK)), op(1, 3, 4, get("k"), missing())}, Illegal},
		{"concurrent put and get may see either", []porcupine.Operation{
			op(0, 1, 10, put("k", "a"), res(OK)), op(1, 2, 3, get("k"), missing()), op(2, 4, 5, get("k"), val("a"))}, Ok},
		{"a read cannot go back in time", []porcupine.Operation{
			op(0, 1, 10, put("k", "a"), res(OK)), op(1, 2, 3, get("k"), val("a")), op(2, 4, 5, get("k"), missing())}, Illegal},
		{"append executed once", []porcupine.Operation{
			op(0, 1, 2, app("k", "x"), res(OK)), op(1, 3, 4, get("k"), val("x"))}, Ok},
		{"append executed twice (no dedup)", []porcupine.Operation{
			op(0, 1, 2, app("k", "x"), res(OK)), op(1, 3, 4, get("k"), val("xx"))}, Illegal},
		{"CAS on a missing key", []porcupine.Operation{
			op(0, 1, 2, Input{Kind: CAS, Key: "k", Expect: "a", Value: "b"}, res(NoKey))}, Ok},
		{"CAS success claimed on a missing key", []porcupine.Operation{
			op(0, 1, 2, Input{Kind: CAS, Key: "k", Expect: "a", Value: "b"}, res(OK))}, Illegal},
		{"CAS with create", []porcupine.Operation{
			op(0, 1, 2, Input{Kind: CAS, Key: "k", Value: "b", Create: true}, res(OK)), op(0, 3, 4, get("k"), val("b"))}, Ok},
		{"CAS mismatch leaves the value", []porcupine.Operation{
			op(0, 1, 2, put("k", "a"), res(OK)),
			op(0, 3, 4, Input{Kind: CAS, Key: "k", Expect: "z", Value: "b"}, res(CASFailed)),
			op(0, 5, 6, get("k"), val("a"))}, Ok},
		{"a key holding the empty string exists", []porcupine.Operation{
			op(0, 1, 2, put("k", ""), res(OK)), op(0, 3, 4, get("k"), missing())}, Illegal},
		{"keys are independent", []porcupine.Operation{
			op(0, 1, 2, put("a", "1"), res(OK)), op(1, 3, 4, get("b"), missing()), op(1, 5, 6, get("a"), val("1"))}, Ok},
	}
	for _, c := range cases {
		if got := check(c.h); got != c.want {
			t.Errorf("%s: verdict %s, want %s", c.name, got, c.want)
		}
	}
}

func TestJSONRoundTrip(t *testing.T) {
	h := []porcupine.Operation{
		op(0, 1, 2, put("k", "a"), res(OK)),
		op(1, 3, math.MaxInt64>>1, Input{Kind: CAS, Key: "k", Expect: "a", Value: "b", Create: true}, res(CASFailed)),
		op(2, 4, 5, get("k"), val("a")),
	}
	p := filepath.Join(t.TempDir(), "h.json")
	if err := WriteJSON(p, h); err != nil {
		t.Fatal(err)
	}
	back, err := ReadJSON(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != len(h) {
		t.Fatal("length")
	}
	for i := range h {
		if back[i].Input != h[i].Input || back[i].Output != h[i].Output || back[i].Call != h[i].Call || back[i].Return != h[i].Return || back[i].ClientId != h[i].ClientId {
			t.Fatalf("op %d changed: %+v vs %+v", i, back[i], h[i])
		}
	}
}
