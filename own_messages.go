package pubsub

import (
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// ownMessages holds the messages that the router has published itself and doesn't gossip about yet. At
// first the router is the only node that has them. Gossip would bring it requests, and the answers
// would share its uplink with the pushes that all other nodes wait for.
//
// As a tracer, it sees which pushes have left the send queues.
type ownMessages struct {
	noopRawTracer
	gs *GossipSubRouter

	sync.Mutex
	held map[string]*ownMessage
}

type ownMessage struct {
	msg        *Message
	pushing    map[peer.ID]*RPC // the pushes that aren't sent yet
	shown      bool             // whether a peer has shown that it has the message
	heartbeats int              // the number of heartbeats that left the message out
}

func newOwnMessages(gs *GossipSubRouter) *ownMessages {
	return &ownMessages{gs: gs, held: make(map[string]*ownMessage)}
}

// hold puts a message in the cache, but keeps it out of the gossip until it is released.
func (om *ownMessages) hold(msg *Message) {
	om.Lock()
	defer om.Unlock()

	om.gs.mcache.hold(msg)
	om.held[om.gs.p.idGen.ID(msg)] = &ownMessage{msg: msg, pushing: make(map[peer.ID]*RPC)}
}

// push notes that rpc is about to push a held message to p.
func (om *ownMessages) push(msg *Message, p peer.ID, rpc *RPC) {
	om.Lock()
	defer om.Unlock()

	om.held[om.gs.p.idGen.ID(msg)].pushing[p] = rpc
}

// shown notes that a peer has sent an IHAVE or an IDONTWANT for a message.
func (om *ownMessages) shown(mid string) {
	if om == nil {
		return
	}

	om.Lock()
	defer om.Unlock()

	if m, ok := om.held[mid]; ok {
		m.shown = true
	}
}

// release lets the current heartbeat gossip about the messages whose wait is over: no push is left to
// send, a peer has shown that it has the message, or OwnGossipWait heartbeats have left it out.
func (om *ownMessages) release() {
	if om == nil {
		return
	}

	om.Lock()
	defer om.Unlock()

	for mid, m := range om.held {
		if len(m.pushing) > 0 && !m.shown && m.heartbeats < om.gs.params.OwnGossipWait {
			m.heartbeats++
			continue
		}
		om.gs.mcache.Put(m.msg)
		delete(om.held, mid)
	}
}

var _ RawTracer = (*ownMessages)(nil)

// SendRPCCompleted notes the pushes that have left the send queue.
func (om *ownMessages) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	om.pushed(rpc, p)
}

// DropRPC notes the pushes that are never sent.
func (om *ownMessages) DropRPC(rpc *RPC, p peer.ID) {
	om.pushed(rpc, p)
}

// pushed notes that no push to p is left to send, if rpc is one. It can also be an answer to p's request.
func (om *ownMessages) pushed(rpc *RPC, p peer.ID) {
	om.Lock()
	defer om.Unlock()

	for _, m := range om.held {
		if m.pushing[p] == rpc {
			delete(m.pushing, p)
		}
	}
}

// OnClosedOutboundStream drops the pushes to a peer that is gone.
func (om *ownMessages) OnClosedOutboundStream(p peer.ID) {
	om.Lock()
	defer om.Unlock()

	for _, m := range om.held {
		delete(m.pushing, p)
	}
}
