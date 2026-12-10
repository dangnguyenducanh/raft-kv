// Package transport is the seam between the replicated servers and the
// network. The interface is deliberately weak (asynchronous, best effort, may
// drop, duplicate and reorder) because that is all Raft needs, and it is also
// the easiest model to inject faults into.
package transport

import (
	"fmt"

	"github.com/dangnguyenducanh/raft-kv/internal/pb"
)

// Addr names one replica: "g<group>/n<id>".
type Addr string

func AddrOf(group uint32, id uint64) Addr { return Addr(fmt.Sprintf("g%d/n%d", group, id)) }

// Transport sends envelopes. Send never blocks and never reports failure: a
// message that cannot be delivered is simply lost.
type Transport interface {
	Send(to Addr, env *pb.Envelope)
}

// Handler receives envelopes from the network. Implementations of Transport
// call it from their own goroutines, so a Handler must be safe for that (the
// production host just pushes the envelope into the replica's mailbox).
type Handler func(from Addr, env *pb.Envelope)
