package pubsub

import (
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"
)

// The push-pull extension.
//
// A router that forwards by push and pull relies on its peer to ask for a message that it only announces
// (pushpull.go). With a field of gossipsub v1.3's Extensions control message a peer says that it does:
// each router sends it in the first message on a stream, so its peers know it before they graft it.
//
// The field says how its sender receives, and nothing about what it sends. A router that sets it
//
//   - reads an IHAVE from a mesh peer at any time, and not at a heartbeat only;
//   - asks one announcer at a time, and the next one if no answer comes;
//   - accepts at least PushPullIHaves RPCs with an IHAVE from a peer in a heartbeat.
//
// Under WithPushPullExtension a router announces only to the peers that have said so, and pushes to the
// others as gossipsub does. So the routers of a network can start with push-pull at different times.

// PushPullIHaves is how many RPCs with an IHAVE a router with the extension accepts from a peer in a
// heartbeat, at least. It is what WithAnnounceLimit may count on towards the peers that have it.
const PushPullIHaves = 512

// WithPushPullExtension tells the peers that this router takes announcements in place of pushes. With
// WithPushPull, the router then uses push-pull only towards the peers that have said the same. Alone, it
// still pushes to every mesh peer. The router has to receive as the field says, so these options come
// before this one: a MaxIHaveMessages of PushPullIHaves or more, WithIHaveOnlyLimit, WithIWantDiscipline
// and WithOfferTable.
func WithPushPullExtension() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("the push-pull extension requires a gossipsub router")
		}
		if gs.params.MaxIHaveMessages < PushPullIHaves || !gs.limits.ihaveOnly {
			return fmt.Errorf("the push-pull extension needs a limit of at least %d RPCs with an IHAVE, not %d (IHAVEs only: %t)",
				PushPullIHaves, gs.params.MaxIHaveMessages, gs.limits.ihaveOnly)
		}
		if gs.iwantAsked == nil || gs.offerTable == nil {
			return fmt.Errorf("the push-pull extension requires WithIWantDiscipline and WithOfferTable first")
		}
		gs.extensions.myExtensions.PushPull = true
		return nil
	}
}

// WithPushPullByExtension uses push-pull only towards the peers that have said the extension, as
// WithPushPullExtension does, but doesn't say it. So the router's own peers keep pushing to it: a router
// with a fast link may prefer that, because it has the messages sooner. Requires WithPushPull first.
func WithPushPullByExtension() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.pushPull == nil {
			return fmt.Errorf("push-pull by the peers' extension requires WithPushPull first")
		}
		gs.pushPull.byExtension = true
		return nil
	}
}

// WithPushesCounted counts a relay's pushes to mesh peers that don't take announcements towards
// WithPushPull's r: a relay with r or more such peers that lack the message only announces it to the
// others. Without the option those pushes come on top of the r. Requires WithPushPullExtension or
// WithPushPullByExtension first.
func WithPushesCounted() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.pushPull == nil || !gs.readsPushPullExtension() {
			return fmt.Errorf("counting the pushes to other peers requires WithPushPull and an option for its extension first")
		}
		gs.pushPull.countAll = true
		return nil
	}
}

// readsPushPullExtension reports whether the router heeds the extension of its peers. Event loop, or
// after the options.
func (gs *GossipSubRouter) readsPushPullExtension() bool {
	return gs.extensions.myExtensions.PushPull || gs.pushPull != nil && gs.pushPull.byExtension
}

// takesAnnouncements reports whether push-pull applies towards p: always without the extension, and with
// it only if p has said that it takes announcements. Event loop.
func (gs *GossipSubRouter) takesAnnouncements(p peer.ID) bool {
	return !gs.readsPushPullExtension() || gs.extensions.peerExtensions[p].PushPull
}

// PushPullPeers returns the connected peers that have said that they take announcements in place of
// pushes. ok is false without WithPushPullExtension and WithPushPullByExtension.
func (p *PubSub) PushPullPeers() (peers []peer.ID, ok bool) {
	gs, isGossip := p.rt.(*GossipSubRouter)
	if !isGossip || !gs.readsPushPullExtension() {
		return nil, false
	}
	gs.extensions.pushPullPeers.Range(func(q, _ any) bool {
		peers = append(peers, q.(peer.ID))
		return true
	})
	return peers, true
}
