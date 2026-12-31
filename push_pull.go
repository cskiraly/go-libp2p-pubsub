package pubsub

import (
	"maps"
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
		gs.published(msg) {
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
	// when each RPC was sent, or zero while it waits in the send queue
	rpcs map[peer.ID]map[*RPC]time.Time
}

func newIHaveCounter(interval time.Duration) *ihaveCounter {
	return &ihaveCounter{interval: interval, rpcs: make(map[peer.ID]map[*RPC]time.Time)}
}

// expired returns a function that tells whether an RPC sent at a certain time no longer counts.
func (ic *ihaveCounter) expired() func(sent time.Time) bool {
	start := time.Now().Add(-ic.interval)
	return func(sent time.Time) bool { return !sent.IsZero() && sent.Before(start) }
}

// count returns the number of RPCs with an IHAVE that count towards the limit of the peer.
func (ic *ihaveCounter) count(p peer.ID) (n int) {
	ic.Lock()
	defer ic.Unlock()

	expired := ic.expired()
	for _, sent := range ic.rpcs[p] {
		if !expired(sent) {
			n++
		}
	}
	return n
}

// expire forgets the RPCs that no longer count. The peers are those with an open stream.
func (ic *ihaveCounter) expire(peers map[peer.ID]protocol.ID) {
	if ic == nil {
		return
	}

	ic.Lock()
	defer ic.Unlock()

	expired := ic.expired()
	for p, rpcs := range ic.rpcs {
		if _, ok := peers[p]; !ok {
			ic.queueGone(p)
		}
		maps.DeleteFunc(rpcs, func(_ *RPC, sent time.Time) bool { return expired(sent) })
		if len(rpcs) == 0 {
			delete(ic.rpcs, p)
		}
	}
}

// queueGone counts the RPCs in the send queue of an earlier stream as sent now. The last one may have been
// sent, and SendRPCCompleted comes later. A push too many does less harm than an IHAVE that the peer ignores.
func (ic *ihaveCounter) queueGone(p peer.ID) {
	now := time.Now()
	for rpc, sent := range ic.rpcs[p] {
		if sent.IsZero() {
			ic.rpcs[p][rpc] = now
		}
	}
}

func (ic *ihaveCounter) set(p peer.ID, rpc *RPC, sent time.Time) {
	if ic.rpcs[p] == nil {
		ic.rpcs[p] = make(map[*RPC]time.Time)
	}
	ic.rpcs[p][rpc] = sent
}

var _ RawTracer = (*ihaveCounter)(nil)

// SendRPC is called when an RPC is in the send queue. The RPC can already have been sent by then.
func (ic *ihaveCounter) SendRPC(rpc *RPC, p peer.ID) {
	if len(rpc.GetControl().GetIhave()) == 0 {
		return
	}

	ic.Lock()
	defer ic.Unlock()

	if _, ok := ic.rpcs[p][rpc]; !ok {
		ic.set(p, rpc, time.Time{})
	}
}

// SendRPCCompleted can be called after the stream has closed, and even after the next one has opened.
func (ic *ihaveCounter) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	if len(rpc.GetControl().GetIhave()) == 0 {
		return
	}

	ic.Lock()
	defer ic.Unlock()

	ic.set(p, rpc, time.Now())
}

// OnNewOutboundStream keeps the count, because the peer keeps its own when it reconnects.
func (ic *ihaveCounter) OnNewOutboundStream(p peer.ID, _ protocol.ID) {
	ic.Lock()
	defer ic.Unlock()

	ic.queueGone(p)
}
