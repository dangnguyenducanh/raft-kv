package kv

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

func do(t *testing.T, s *Store, req *pb.Request) *pb.Response {
	t.Helper()
	b, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var resp pb.Response
	if err := proto.Unmarshal(s.Apply(b), &resp); err != nil {
		t.Fatal(err)
	}
	return &resp
}

func req(client, seq uint64, op pb.OpType, key, value string) *pb.Request {
	return &pb.Request{ClientId: client, Seq: seq, Op: op, Key: key, Value: value}
}

func TestPutGetAppend(t *testing.T) {
	s := New()
	if r := do(t, s, req(1, 1, pb.OpType_OP_GET, "a", "")); r.Found || r.Err != pb.Err_OK {
		t.Fatalf("get of a missing key: %+v", r)
	}
	do(t, s, req(1, 2, pb.OpType_OP_PUT, "a", "x"))
	do(t, s, req(1, 3, pb.OpType_OP_APPEND, "a", "y"))
	do(t, s, req(1, 4, pb.OpType_OP_APPEND, "b", "z")) // append creates the key
	if r := do(t, s, req(1, 5, pb.OpType_OP_GET, "a", "")); !r.Found || r.Value != "xy" {
		t.Fatalf("get a: %+v", r)
	}
	if r := do(t, s, req(1, 6, pb.OpType_OP_GET, "b", "")); !r.Found || r.Value != "z" {
		t.Fatalf("get b: %+v", r)
	}
}

// An empty value is a value: the key exists (D10).
func TestEmptyValueExists(t *testing.T) {
	s := New()
	do(t, s, req(1, 1, pb.OpType_OP_PUT, "a", ""))
	if r := do(t, s, req(1, 2, pb.OpType_OP_GET, "a", "")); !r.Found || r.Value != "" {
		t.Fatalf("%+v", r)
	}
}

func TestCAS(t *testing.T) {
	s := New()
	cas := func(seq uint64, expect, val string, create bool) pb.Err {
		return do(t, s, &pb.Request{ClientId: 1, Seq: seq, Op: pb.OpType_OP_CAS, Key: "k", Expect: expect, Value: val, Create: create}).Err
	}
	if e := cas(1, "", "v1", false); e != pb.Err_NO_KEY {
		t.Fatalf("CAS on a missing key without create: %v", e)
	}
	if e := cas(2, "", "v1", true); e != pb.Err_OK {
		t.Fatalf("CAS with create: %v", e)
	}
	if e := cas(3, "other", "v2", false); e != pb.Err_CAS_FAILED {
		t.Fatalf("CAS with a wrong expectation: %v", e)
	}
	if e := cas(4, "other", "v2", true); e != pb.Err_CAS_FAILED { // create does not override a mismatch
		t.Fatalf("CAS create on an existing key: %v", e)
	}
	if e := cas(5, "v1", "v2", false); e != pb.Err_OK {
		t.Fatalf("CAS with the right expectation: %v", e)
	}
	if r := do(t, s, req(1, 6, pb.OpType_OP_GET, "k", "")); r.Value != "v2" {
		t.Fatalf("value after CAS: %+v", r)
	}
}

// Exactly-once (SPEC 5.7): a retransmission returns the first reply and does
// not execute again; an older request is ignored.
func TestSessionDedup(t *testing.T) {
	s := New()
	do(t, s, req(7, 1, pb.OpType_OP_PUT, "a", "x"))
	first := do(t, s, req(7, 2, pb.OpType_OP_APPEND, "a", "y"))
	again := do(t, s, req(7, 2, pb.OpType_OP_APPEND, "a", "y"))
	if !proto.Equal(first, again) {
		t.Fatalf("retransmission got a different reply: %+v vs %+v", first, again)
	}
	if st := do(t, s, req(7, 1, pb.OpType_OP_PUT, "a", "OLD")); st.Err != pb.Err_STALE {
		t.Fatalf("an older request must be answered STALE, got %+v", st)
	}
	if r := do(t, s, req(8, 1, pb.OpType_OP_GET, "a", "")); r.Value != "xy" {
		t.Fatalf("append executed twice, or the old put ran again: %q", r.Value)
	}
	// a cached Get reply is returned as it was, even if the value changed since
	g1 := do(t, s, req(9, 1, pb.OpType_OP_GET, "a", ""))
	do(t, s, req(8, 2, pb.OpType_OP_PUT, "a", "changed"))
	g2 := do(t, s, req(9, 1, pb.OpType_OP_GET, "a", ""))
	if g1.Value != "xy" || g2.Value != "xy" {
		t.Fatalf("cached Get reply: %q then %q", g1.Value, g2.Value)
	}
}

func TestMalformedCommandIsIgnored(t *testing.T) {
	s := New()
	d := s.Digest()
	if out := s.Apply([]byte{0xff, 0xff, 0xff}); out != nil {
		t.Fatalf("got a reply to garbage: %x", out)
	}
	if s.Digest() != d {
		t.Fatal("garbage changed the state")
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New()
	do(t, s, req(1, 1, pb.OpType_OP_PUT, "b", "2"))
	do(t, s, req(2, 1, pb.OpType_OP_PUT, "a", "1"))
	do(t, s, req(2, 2, pb.OpType_OP_PUT, "e", ""))
	do(t, s, req(3, 1, pb.OpType_OP_GET, "zz", ""))
	snap := s.Snapshot()
	r := New()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if r.Digest() != s.Digest() {
		t.Fatal("restored store differs")
	}
	// the session table survived: a retransmission is still deduplicated
	if got := do(t, r, req(2, 2, pb.OpType_OP_PUT, "e", "NEW")); got.Err != pb.Err_OK {
		t.Fatalf("%+v", got)
	}
	if g := do(t, r, req(5, 1, pb.OpType_OP_GET, "e", "")); g.Value != "" || !g.Found {
		t.Fatalf("retransmission after restore was executed again: %+v", g)
	}
	// encoding is deterministic, whatever the map order
	for i := 0; i < 20; i++ {
		if string(s.Snapshot()) != string(snap) {
			t.Fatal("snapshot bytes differ between calls")
		}
	}
}

func TestRestoreRejectsCorruption(t *testing.T) {
	s := New()
	do(t, s, req(1, 1, pb.OpType_OP_PUT, "key", "value"))
	snap := s.Snapshot()
	for _, bad := range [][]byte{snap[:len(snap)-1], append(append([]byte(nil), snap...), 0), {0x80}, {5}} {
		d := New()
		if err := d.Restore(bad); err == nil {
			t.Errorf("accepted corrupt snapshot %x", bad)
		}
	}
}
