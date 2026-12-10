// kvctl is a small client for ad-hoc use.
//
//	kvctl --servers 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 put k v      one plain group
//	kvctl --book book.txt --ctrl g100 get k                                    sharded store
//	kvctl --book book.txt --ctrl g100 join g1                                  controller: add group 1 (its replicas come from the book)
//	kvctl --book book.txt --ctrl g100 leave g1 | move 3 g2 | query [num]
//	kvctl --book book.txt status g1/n2                                         Admin status of one replica (needs --admin on the server)
//
// get put append cas work against --servers or, with --ctrl, against the sharded store.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/dangnguyenducanh/raft-kv/internal/host"
	"github.com/dangnguyenducanh/raft-kv/internal/pb"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

type doer interface {
	Do(context.Context, *pb.Request) (*pb.Response, int, error)
}

func main() {
	servers := flag.String("servers", "", "host:port list of one plain group, in replica id order")
	bookFile := flag.String("book", "", "address book file")
	ctrl := flag.String("ctrl", "", "controller group, e.g. g100 (sharded store / controller commands)")
	timeout := flag.Duration("timeout", 30*time.Second, "give up after this long")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		log.Fatal("usage: kvctl [flags] get|put|append|cas|join|leave|move|query|status ...")
	}
	var book map[transport.Addr]string
	if *bookFile != "" {
		var err error
		if book, err = host.ReadBook(*bookFile); err != nil {
			log.Fatal(err)
		}
	}
	pool := host.NewPool()
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if args[0] == "status" {
		hp := book[transport.Addr(args[1])]
		cc, err := grpc.NewClient(hp, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		st, err := pb.NewAdminClient(cc).Status(ctx, &pb.StatusReq{})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%+v\n", st)
		return
	}

	var kvck doer
	var ctrlck doer
	if *ctrl != "" {
		var g uint32
		fmt.Sscanf(*ctrl, "g%d", &g)
		names, hps := host.GroupServers(book, g)
		ctrlck = host.NewClerk(pool, hps)
		kvck = host.NewShardClerk(pool, book, names)
	} else if *servers != "" {
		kvck = host.NewClerk(pool, strings.Split(*servers, ","))
	}
	need := func(n int) {
		if len(args) < n+1 {
			log.Fatalf("%s needs %d arguments", args[0], n)
		}
	}
	run := func(c doer, r *pb.Request) *pb.Response {
		if c == nil {
			log.Fatal("give --servers (one group) or --book and --ctrl")
		}
		resp, attempts, err := c.Do(ctx, r)
		if err != nil {
			log.Fatal(err)
		}
		_ = attempts
		return resp
	}
	switch args[0] {
	case "get":
		need(1)
		r := run(kvck, &pb.Request{Op: pb.OpType_OP_GET, Key: args[1]})
		if !r.Found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(r.Value)
	case "put":
		need(2)
		run(kvck, &pb.Request{Op: pb.OpType_OP_PUT, Key: args[1], Value: args[2]})
		fmt.Println("OK")
	case "append":
		need(2)
		run(kvck, &pb.Request{Op: pb.OpType_OP_APPEND, Key: args[1], Value: args[2]})
		fmt.Println("OK")
	case "cas":
		need(3)
		r := run(kvck, &pb.Request{Op: pb.OpType_OP_CAS, Key: args[1], Expect: args[2], Value: args[3], Create: len(args) > 4 && args[4] == "create"})
		fmt.Println(r.Err)
	case "join", "leave":
		need(1)
		req := &pb.Request{Op: pb.OpType_OP_JOIN}
		if args[0] == "leave" {
			req.Op = pb.OpType_OP_LEAVE
		}
		for _, a := range args[1:] {
			var g uint32
			fmt.Sscanf(a, "g%d", &g)
			names, _ := host.GroupServers(book, g)
			if len(names) == 0 {
				log.Fatalf("group %s is not in the book", a)
			}
			if req.Op == pb.OpType_OP_JOIN {
				req.Join = append(req.Join, &pb.GroupServers{Gid: uint64(g), Servers: names})
			} else {
				req.Leave = append(req.Leave, uint64(g))
			}
		}
		run(ctrlck, req)
		fmt.Println("OK")
	case "move":
		need(2)
		shard, _ := strconv.Atoi(args[1])
		var g uint32
		fmt.Sscanf(args[2], "g%d", &g)
		run(ctrlck, &pb.Request{Op: pb.OpType_OP_MOVE, Shard: uint32(shard), Gid: uint64(g)})
		fmt.Println("OK")
	case "query":
		num := int64(-1)
		if len(args) > 1 {
			num, _ = strconv.ParseInt(args[1], 10, 64)
		}
		r := run(ctrlck, &pb.Request{Op: pb.OpType_OP_QUERY, Num: num})
		fmt.Printf("config %d shards %v\n", r.Config.Num, r.Config.Shards)
		for _, g := range r.Config.Groups {
			fmt.Printf("  group %d: %v\n", g.Gid, g.Servers)
		}
	default:
		log.Fatalf("unknown command %q", args[0])
	}
}
