// maelstrom-node runs one replica of my Raft KV as a Maelstrom node, so that
// Jepsen's own linearizability checker (not my Porcupine model) judges it:
//
//	maelstrom test -w lin-kv --bin scripts/maelstrom-node.sh --node-count 3 ...
//
// Maelstrom speaks JSON lines on stdin/stdout. Client messages read, write and
// cas become Get, Put and CAS requests of the replica; Raft messages travel as
// the protobuf Envelope, base64 inside a message of type "raft". The replica
// is the same replica.Replica the production host drives, with the real WAL in
// the directory given as the first argument.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/raft"
	"github.com/dangnguyenducanh/raft-kv/internal/replica"
	"github.com/dangnguyenducanh/raft-kv/internal/storage/wal"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type body struct {
	Type      string          `json:"type"`
	MsgID     *int64          `json:"msg_id,omitempty"`
	InReplyTo *int64          `json:"in_reply_to,omitempty"`
	NodeID    string          `json:"node_id,omitempty"`
	NodeIDs   []string        `json:"node_ids,omitempty"`
	Key       json.RawMessage `json:"key,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
	From      json.RawMessage `json:"from,omitempty"`
	To        json.RawMessage `json:"to,omitempty"`
	Code      int             `json:"code,omitempty"`
	Text      string          `json:"text,omitempty"`
	Data      []byte          `json:"data,omitempty"` // type "raft": marshalled pb.Envelope
}

type message struct {
	Src  string `json:"src"`
	Dest string `json:"dest"`
	Body body   `json:"body"`
}

// Error codes of the Maelstrom protocol. Definite ones tell the checker that
// the operation did not happen; 13 (crash) says it may have.
const (
	errUnavailable  = 11 // definite
	errCrash        = 13 // indefinite
	errNoKey        = 20 // definite
	errPrecondition = 22 // definite
)

type node struct {
	id     string
	rep    *replica.Replica
	mail   chan func()
	fwd    map[int64]message // forwarded client requests by forward id (loop goroutine only)
	fwdSeq int64
	outM   sync.Mutex
	out    *bufio.Writer
}

func (n *node) emit(dest string, b body) {
	n.outM.Lock()
	defer n.outM.Unlock()
	line, err := json.Marshal(message{Src: n.id, Dest: dest, Body: b})
	if err != nil {
		log.Fatal(err)
	}
	n.out.Write(line)
	n.out.WriteByte('\n')
	n.out.Flush()
}

// Send implements transport.Transport: "g1/n2" is the Maelstrom node "n2".
func (n *node) Send(to transport.Addr, env *pb.Envelope) {
	data, err := proto.Marshal(env)
	if err != nil {
		log.Fatal(err)
	}
	n.emit(string(to)[strings.Index(string(to), "/")+1:], body{Type: "raft", Data: data})
}

func (n *node) reply(m message, b body) {
	b.InReplyTo = m.Body.MsgID
	n.emit(m.Src, b)
}

func (n *node) fail(m message, code int, text string) {
	n.reply(m, body{Type: "error", Code: code, Text: text})
}

// request turns a client message into the replica's request.
func request(m message) *pb.Request {
	b := m.Body
	req := &pb.Request{Key: string(b.Key)}
	switch b.Type {
	case "read":
		req.Op = pb.OpType_OP_GET
	case "write":
		req.Op, req.Value = pb.OpType_OP_PUT, string(b.Value)
	case "cas":
		req.Op, req.Expect, req.Value = pb.OpType_OP_CAS, string(b.From), string(b.To)
	default:
		return nil
	}
	h := fnv.New64a()
	h.Write([]byte(m.Src))
	req.ClientId = h.Sum64() | 1
	if b.MsgID != nil {
		req.Seq = uint64(*b.MsgID) + 1
	}
	return req
}

// answer sends the client the reply to its message m. After the proposal an
// answer of NOT_LEADER (the leader was deposed) does not say whether the entry
// survives, so for writes and cas it is an indefinite failure; a read that
// fails changed nothing.
func (n *node) answer(m message, r *pb.Response) {
	t := m.Body.Type
	switch r.Err {
	case pb.Err_OK:
		if t == "read" {
			n.reply(m, body{Type: "read_ok", Value: json.RawMessage(r.Value)})
		} else {
			n.reply(m, body{Type: t + "_ok"})
		}
	case pb.Err_NO_KEY:
		n.fail(m, errNoKey, "key does not exist")
	case pb.Err_CAS_FAILED:
		n.fail(m, errPrecondition, "expected value does not match")
	default:
		if t == "read" {
			n.fail(m, errUnavailable, r.Err.String())
		} else {
			n.fail(m, errCrash, r.Err.String())
		}
	}
}

func nodeName(replicaID uint64) string { return "n" + strconv.FormatUint(replicaID-1, 10) }

// client serves a client message: at the leader directly, elsewhere by
// forwarding it to the leader the replica knows (Maelstrom clients pick a
// random node, two thirds of the time a follower) and relaying the answer.
func (n *node) client(m message) {
	req := request(m)
	if req == nil {
		n.fail(m, 10, "not supported")
		return
	}
	st := n.rep.R.Status()
	switch {
	case st.Role == raft.Leader:
		n.rep.HandleClient(req, func(r *pb.Response) { n.answer(m, r) })
	case st.Lead == 0:
		n.fail(m, errUnavailable, "no leader known") // nothing was proposed: definite
	default:
		n.fwdSeq++
		id := n.fwdSeq
		n.fwd[id] = m
		data, _ := proto.Marshal(req)
		n.emit(nodeName(st.Lead), body{Type: "fwd", MsgID: &id, Data: data})
	}
}

// forwarded handles a request a follower sent to me.
func (n *node) forwarded(m message) {
	var req pb.Request
	if err := proto.Unmarshal(m.Body.Data, &req); err != nil {
		log.Fatal(err)
	}
	if n.rep.R.Status().Role != raft.Leader {
		n.reply(m, body{Type: "fwd_resp", Code: errUnavailable}) // not proposed: definite
		return
	}
	n.rep.HandleClient(&req, func(r *pb.Response) {
		data, _ := proto.Marshal(r)
		n.reply(m, body{Type: "fwd_resp", Data: data})
	})
}

// forwardAnswer relays the leader's answer to the client that asked me.
func (n *node) forwardAnswer(m message) {
	if m.Body.InReplyTo == nil {
		return
	}
	orig, ok := n.fwd[*m.Body.InReplyTo]
	if !ok {
		return
	}
	delete(n.fwd, *m.Body.InReplyTo)
	if m.Body.Code != 0 {
		n.fail(orig, m.Body.Code, "leader not available")
		return
	}
	var r pb.Response
	if err := proto.Unmarshal(m.Body.Data, &r); err != nil {
		log.Fatal(err)
	}
	n.answer(orig, &r)
}

func main() {
	dir := os.TempDir()
	if len(os.Args) > 1 {
		dir = os.Args[1]
	}
	snap := 16 << 10 // small, so a 60 s run compacts and InstallSnapshot happens after partitions
	n := &node{mail: make(chan func(), 4096), out: bufio.NewWriter(os.Stdout), fwd: map[int64]message{}}
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 1<<20), 64<<20)
		for sc.Scan() {
			var m message
			if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
				log.Fatalf("bad message %q: %v", sc.Text(), err)
			}
			n.mail <- func() { n.handle(m, dir, snap) }
		}
		os.Exit(0) // Maelstrom closed stdin: the test is over
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	for {
		select {
		case <-tick.C:
			if n.rep != nil {
				n.rep.Tick()
			}
		case f := <-n.mail:
			f()
		}
	drain:
		for i := 0; i < 256; i++ {
			select {
			case f := <-n.mail:
				f()
			default:
				break drain
			}
		}
		if n.rep != nil {
			if err := n.rep.Pump(); err != nil {
				log.Fatalf("fail-stop: %v", err)
			}
		}
	}
}

func (n *node) handle(m message, dir string, snap int) {
	switch m.Body.Type {
	case "init":
		n.id = m.Body.NodeID
		ids := slices.Clone(m.Body.NodeIDs)
		slices.Sort(ids)
		var peers []uint64
		var self uint64
		for _, s := range ids {
			v, err := strconv.ParseUint(strings.TrimPrefix(s, "n"), 10, 64)
			if err != nil {
				log.Fatalf("node id %q", s)
			}
			peers = append(peers, v+1) // ids of my Raft start at 1; Maelstrom's n0 is the first node
			if s == n.id {
				self = v + 1
			}
		}
		w, err := wal.Open(filepath.Join(dir, n.id), wal.Options{})
		if err != nil {
			log.Fatal(err)
		}
		n.rep, err = replica.New(replica.Config{
			Kind: replica.KV, Group: 1, ID: self, Peers: peers, Storage: w, Transport: addrMap{n},
			Rand: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), self)), SnapBytes: snap,
		})
		if err != nil {
			log.Fatal(err)
		}
		n.reply(m, body{Type: "init_ok"})
	case "raft":
		var env pb.Envelope
		if err := proto.Unmarshal(m.Body.Data, &env); err != nil {
			log.Fatal(err)
		}
		from, _ := strconv.ParseUint(strings.TrimPrefix(m.Src, "n"), 10, 64)
		n.rep.Recv(transport.AddrOf(1, from+1), &env)
	case "fwd":
		n.forwarded(m)
	case "fwd_resp":
		n.forwardAnswer(m)
	default:
		n.client(m)
	}
}

// addrMap maps my replica addresses ("g1/n<k>", k from 1) to Maelstrom's node
// names ("n<k-1>", k-1 from 0).
type addrMap struct{ n *node }

func (a addrMap) Send(to transport.Addr, env *pb.Envelope) {
	var g uint32
	var id uint64
	fmt.Sscanf(string(to), "g%d/n%d", &g, &id)
	a.n.Send(transport.Addr(fmt.Sprintf("g1/n%d", id-1)), env)
}
