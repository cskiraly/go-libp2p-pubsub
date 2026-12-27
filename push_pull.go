package pubsub

import (
	"github.com/libp2p/go-libp2p/core/peer"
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
	csum := computeChecksum(gs.p.idGen.ID(msg))
	var peers []peer.ID
	for p := range gs.mesh[topic] {
		if _, ok := gs.unwanted[p][csum]; ok {
			push--
			continue
		}
		// Direct peers always get a push, and so does a peer without IDONTWANT, which can't be expected
		// to follow the rules.
		_, candidate := tosend[p]
		_, direct := gs.direct[p]
		if candidate && !direct && gs.feature(GossipSubFeatureIdontwant, gs.peers[p]) {
			peers = append(peers, p)
		}
	}

	// Choose at random, so that routers with the same mesh peers push to different ones.
	shufflePeers(peers)
	return peers[min(max(push, 0), len(peers)):]
}
