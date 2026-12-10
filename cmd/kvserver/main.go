// kvserver runs one replica of one Raft group: a plain KV group, the shard
// controller group, or a replica group of the sharded store.
//
//	kvserver --kind kv --group 1 --id 2 --book book.txt --data data/g1n2 [--fsync sync|none] [--admin]
//	kvserver --kind shardkv --group 1 --id 1 --book book.txt --ctrl g100/n1,g100/n2,g100/n3 --data ...
//
// book.txt lists every replica of every group: g1/n1=127.0.0.1:7101, one per
// line or comma separated.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/dangnguyenducanh/raft-kv/internal/host"
	"github.com/dangnguyenducanh/raft-kv/internal/replica"
	"github.com/dangnguyenducanh/raft-kv/internal/transport"
)

func main() {
	kind := flag.String("kind", "kv", "kv | ctrl | shardkv")
	group := flag.Uint("group", 1, "group number")
	id := flag.Uint64("id", 1, "replica id inside the group (1-based)")
	bookFile := flag.String("book", "", "address book file")
	peers := flag.String("peers", "", "address book as comma separated g1/n1=host:port entries (instead of --book)")
	ctrl := flag.String("ctrl", "", "controller replicas, comma separated (sharded groups)")
	data := flag.String("data", "", "data directory")
	fsync := flag.String("fsync", "sync", "sync | none (none is for benchmarks only and unsafe: a power loss can lose acknowledged data)")
	snap := flag.Int("snap-bytes", 1<<20, "snapshot when the retained log exceeds this many bytes")
	ticks := flag.String("election-ticks", "30,60", "election timeout range in 10 ms ticks, lo,hi (drawn uniformly from [lo, hi))")
	admin := flag.Bool("admin", false, "serve the fault-injection Admin service (tests only)")
	flag.Parse()

	var book map[transport.Addr]string
	var err error
	if *bookFile != "" {
		book, err = host.ReadBook(*bookFile)
	} else {
		book, err = host.ParseBook(*peers)
	}
	if err != nil || len(book) == 0 {
		log.Fatalf("kvserver: need --book or --peers: %v", err)
	}
	if *data == "" {
		log.Fatal("kvserver: --data is required")
	}
	var ctrlAddrs []transport.Addr
	for _, a := range strings.Split(*ctrl, ",") {
		if a = strings.TrimSpace(a); a != "" {
			ctrlAddrs = append(ctrlAddrs, transport.Addr(a))
		}
	}
	var et [2]int
	if _, err := fmt.Sscanf(*ticks, "%d,%d", &et[0], &et[1]); err != nil {
		log.Fatalf("kvserver: bad --election-ticks %q", *ticks)
	}
	h, err := host.Start(host.Options{
		Kind: replica.Kind(*kind), Group: uint32(*group), ID: *id, Book: book, Ctrl: ctrlAddrs,
		Dir: *data, NoFsync: *fsync == "none", SnapBytes: *snap, Admin: *admin, ElectionTicks: et,
	})
	if err != nil {
		log.Fatalf("kvserver: %v", err)
	}
	fmt.Printf("kvserver g%d/n%d (%s) listening on %s, fsync=%s\n", *group, *id, *kind, h.Addr(), *fsync)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	h.Close()
}
