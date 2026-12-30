package pubsub

import (
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// announceInstead returns the peers to which the router announces a message with an IHAVE, instead of
// pushing it. It chooses them among tosend, the peers that would otherwise get a push.
func (gs *GossipSubRouter) announceInstead(msg *Message, tosend map[peer.ID]struct{}) []peer.ID {
	topic, size := msg.GetTopic(), len(msg.GetData())
	if gs.params.PushPull == nil || !gs.params.PushPull(topic, size) ||
		size < gs.params.IDontWantMessageThreshold || // nodes send no IDONTWANT for it
		msg.ReceivedFrom == gs.p.host.ID() { // no other node has it yet
		return nil
	}

	// A mesh peer that has sent an IDONTWANT has the message and can pass it on, so it saves a push.
	push := gs.params.PushPullPeers
	mid := gs.p.idGen.ID(msg)
	csum := computeChecksum(mid)
	var peers []peer.ID
	for p := range gs.mesh[topic] {
		_, unwanted := gs.unwanted[p][csum]
		if _, idontwant := gs.holders.has(p, mid); unwanted || idontwant {
			push--
			continue
		}
		// Direct peers always get a push, and so does a peer without IDONTWANT, which can't be expected
		// to follow the rules.
		_, candidate := tosend[p]
		_, direct := gs.direct[p]
		if !candidate || direct {
			continue
		}
		if gs.params.PushPullByExtension && !gs.extensions.peerExtensions[p].PushPull {
			push--
			continue
		}
		if gs.feature(GossipSubFeatureIdontwant, gs.peers[p]) {
			peers = append(peers, p)
		}
	}

	// Choose at random, so that routers with the same mesh peers push to different ones.
	shufflePeers(peers)
	announce := peers[min(max(push, 0), len(peers)):]

	// A peer ignores the IHAVEs beyond its limit, so push to it instead. The router doesn't know the
	// limit of its peers, and assumes that they have its own MaxIHaveMessages and count like it.
	return slices.DeleteFunc(announce, func(p peer.ID) bool {
		return gs.ihaves.count(p) >= gs.params.MaxIHaveMessages
	})
}

// ihaveCounter counts the RPCs with an IHAVE that the router sends to each peer, to estimate how many of
// them the peer has received since its last heartbeat. The router doesn't know when that was, so it
// counts those of a whole heartbeat interval, and those that still wait in the send queue.
type ihaveCounter struct {
	noopRawTracer
	interval time.Duration

	sync.Mutex
	peers map[peer.ID]*ihaveCount
}

type ihaveCount struct {
	queued int
	sent   []time.Time // when they left the send queue, the oldest first
}

func newIHaveCounter(interval time.Duration) *ihaveCounter {
	return &ihaveCounter{interval: interval, peers: make(map[peer.ID]*ihaveCount)}
}

// count returns the number of RPCs with an IHAVE that count towards the limit of the peer.
func (ic *ihaveCounter) count(p peer.ID) int {
	ic.Lock()
	defer ic.Unlock()

	c, ok := ic.peers[p]
	if !ok {
		return 0
	}
	ic.expire(c)
	return c.queued + len(c.sent)
}

// expire forgets the RPCs that were sent more than a heartbeat interval ago.
func (ic *ihaveCounter) expire(c *ihaveCount) {
	start := time.Now().Add(-ic.interval)
	c.sent = slices.DeleteFunc(c.sent, func(t time.Time) bool { return t.Before(start) })
}

var _ RawTracer = (*ihaveCounter)(nil)

func (ic *ihaveCounter) OnNewOutboundStream(p peer.ID, _ protocol.ID) {
	ic.Lock()
	defer ic.Unlock()

	ic.peers[p] = &ihaveCount{}
}

func (ic *ihaveCounter) OnClosedOutboundStream(p peer.ID) {
	ic.Lock()
	defer ic.Unlock()

	delete(ic.peers, p)
}

// SendRPC is called when an RPC is in the send queue. The RPC can already have left it by then, so the
// number of queued RPCs can be negative for a moment.
func (ic *ihaveCounter) SendRPC(rpc *RPC, p peer.ID) {
	ic.Lock()
	defer ic.Unlock()

	if c, ok := ic.peers[p]; ok && len(rpc.GetControl().GetIhave()) > 0 {
		c.queued++
	}
}

func (ic *ihaveCounter) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	ic.Lock()
	defer ic.Unlock()

	if c, ok := ic.peers[p]; ok && len(rpc.GetControl().GetIhave()) > 0 {
		c.queued--
		ic.expire(c)
		c.sent = append(c.sent, time.Now())
	}
}
