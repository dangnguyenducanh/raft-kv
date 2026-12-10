package client

import (
	"math/rand/v2"
	"testing"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// fakeEnv records sends and keeps the timers; advance fires them in order of
// their delay until the clerk sends again, like a real clock would.
type fakeEnv struct {
	sent   []int
	reqs   []*pb.Request
	timers []timer
}

type timer struct {
	d int64
	f func()
}

func (e *fakeEnv) Send(server int, req *pb.Request) {
	e.sent = append(e.sent, server)
	e.reqs = append(e.reqs, req)
}
func (e *fakeEnv) After(d int64, f func()) { e.timers = append(e.timers, timer{d, f}) }

func (e *fakeEnv) advance() {
	n := len(e.reqs)
	for len(e.timers) > 0 && len(e.reqs) == n {
		best := 0
		for i, t := range e.timers {
			if t.d < e.timers[best].d {
				best = i
			}
		}
		t := e.timers[best]
		e.timers = append(e.timers[:best], e.timers[best+1:]...)
		t.f()
	}
}

func newClerk() (*Clerk, *fakeEnv) {
	env := &fakeEnv{}
	return New(42, 3, env, rand.New(rand.NewPCG(1, 2))), env
}

func TestRetriesKeepIdentity(t *testing.T) {
	c, env := newClerk()
	var got *pb.Response
	attempts := 0
	c.Do(&pb.Request{Op: pb.OpType_OP_PUT, Key: "k", Value: "v"}, func(r *pb.Response, n int) { got, attempts = r, n })
	env.advance() // timeout: second attempt, another replica
	env.advance() // timeout: third attempt
	if len(env.reqs) != 3 {
		t.Fatalf("attempts: %d", len(env.reqs))
	}
	for _, r := range env.reqs {
		if r.ClientId != 42 || r.Seq != 1 {
			t.Fatalf("a retry changed the request identity: %+v", r)
		}
	}
	if env.sent[1] == env.sent[0] || env.sent[2] == env.sent[1] {
		t.Fatalf("a timeout must move to another replica: %v", env.sent)
	}
	c.OnResponse(1, &pb.Response{Err: pb.Err_OK})
	if got == nil || attempts != 3 {
		t.Fatalf("done: %v after %d attempts", got, attempts)
	}
	// a late duplicate of the answer does nothing, and the next request gets seq 2
	c.OnResponse(1, &pb.Response{Err: pb.Err_OK})
	c.Do(&pb.Request{Op: pb.OpType_OP_GET, Key: "k"}, func(*pb.Response, int) {})
	if env.reqs[len(env.reqs)-1].Seq != 2 {
		t.Fatal("seq did not advance")
	}
}

func TestNotLeaderFollowsHint(t *testing.T) {
	c, env := newClerk()
	c.Do(&pb.Request{Op: pb.OpType_OP_GET, Key: "k"}, func(*pb.Response, int) {})
	c.OnResponse(1, &pb.Response{Err: pb.Err_NOT_LEADER, LeaderHint: 3}) // replica ids are 1-based
	env.advance()
	if env.sent[len(env.sent)-1] != 2 {
		t.Fatalf("did not go to the hinted leader: %v", env.sent)
	}
	// without a hint it tries the next replica
	last := env.sent[len(env.sent)-1]
	c.OnResponse(1, &pb.Response{Err: pb.Err_NOT_LEADER})
	env.advance()
	if env.sent[len(env.sent)-1] != (last+1)%3 {
		t.Fatalf("no hint: %v", env.sent)
	}
}

func TestStaleAndForeignAnswersAreIgnored(t *testing.T) {
	c, env := newClerk()
	done := false
	c.Do(&pb.Request{Op: pb.OpType_OP_GET, Key: "k"}, func(*pb.Response, int) { done = true })
	c.OnResponse(99, &pb.Response{Err: pb.Err_OK})   // answer to some other request
	c.OnResponse(1, &pb.Response{Err: pb.Err_STALE}) // not an answer
	if done {
		t.Fatal("accepted an answer that is not one")
	}
	_ = env
}

func TestOneOutstandingRequest(t *testing.T) {
	c, _ := newClerk()
	c.Do(&pb.Request{}, func(*pb.Response, int) {})
	defer func() {
		if recover() == nil {
			t.Fatal("second Do while one is outstanding must panic")
		}
	}()
	c.Do(&pb.Request{}, func(*pb.Response, int) {})
}
