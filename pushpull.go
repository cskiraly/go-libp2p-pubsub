package pubsub

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Push-pull forwarding.
//
// Gossipsub pushes a message to every mesh peer that hasn't sent an IDONTWANT for it. Late in a
// message's spread most of these pushes are duplicates. Under WithPushPull a relay pushes the message
// to a few mesh peers and announces it to the others at once, with an IHAVE. A peer that still lacks
// the message asks for it with an ordinary IWANT, and one that has it asks for nothing. Nothing changes
// on the wire.
//
// A relay pushes to r mesh peers less those that have said they hold the message (IDONTWANT), and not
// to the peer it came from or to its publisher. So the pushes give way to announcements as the message
// spreads. Each router ranks its peers by a hash of its own id, the message id and the peer id: two
// relays push one message to different peers, and one relay pushes two messages to different peers. The
// publisher pushes to its whole mesh, since no other node can answer a request yet.
//
// The split applies to the mesh only, and in it to the peers that speak gossipsub v1.2 or later. An older
// peer can't send an IDONTWANT, so it doesn't follow these rules, and it gets the message as gossipsub
// sends it, on top of the r pushes. So do the fanout peers of a router that isn't in the topic's mesh. A
// peer that speaks v1.2 doesn't say whether it follows the rules, so a network should turn push-pull on
// for all its nodes together, or its nodes say it with WithPushPullExtension.
//
// A receiver ignores a peer's IHAVEs past MaxIHaveMessages RPCs in a heartbeat (controllimits.go), and a
// mesh peer that ignores the announcement doesn't learn that this node has the message.
// WithAnnounceLimit counts the IHAVEs sent to each peer, and pushes the message where the peer might
// ignore one more.
//
// WithPushChoice lets the receivers choose: a peer that asked for pushes gets them, and the others only
// announcements. A node with a fast link can so have its messages a round trip sooner, at the price of
// more copies, and nobody has to know anybody's bandwidth.

// pushPull holds WithPushPull's settings.
type pushPull struct {
	match       func(topic string) bool
	r           int
	choice      *PushChoice // WithPushChoice
	countAll    bool        // WithPushesCounted
	byExtension bool        // WithPushPullByExtension
}

// WithPushPull forwards the messages of the topics that match accepts by push and pull: to r mesh peers
// at the most by push, and to the rest of the mesh by an immediate IHAVE. Mesh peers that speak only
// gossipsub v1.0 or v1.1 get the message by push, on top of the r. Under flood publishing the node's own
// messages still go to every peer of the topic.
func WithPushPull(match func(topic string) bool, r int) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("push-pull forwarding requires a gossipsub router")
		}
		if match == nil {
			return fmt.Errorf("push-pull forwarding needs a function that accepts topics")
		}
		if r < 0 {
			return fmt.Errorf("push-pull forwarding pushes to %d peers: want at least 0", r)
		}
		gs.pushPull = &pushPull{match: match, r: r}
		return nil
	}
}

// PushChoice is what a router does with its mesh peers' wishes for pushes (WithPushChoice).
type PushChoice struct {
	// Wants reports whether p asked for pushes. The router asks it for every message that it relays, so
	// a peer may change its mind. It runs in the event loop.
	Wants func(p peer.ID) bool
	// All pushes a message to every mesh peer that asked for pushes and lacks it, whatever WithPushPull's
	// r. Without it these peers share the r pushes.
	All bool
	// Others lets the peers that didn't ask share in the r pushes, over the whole mesh as without the
	// option. Without it they get announcements only.
	Others bool
}

// WithPushChoice makes push-pull follow the peers' wishes for pushes. How they reach the router is the
// caller's matter: nothing here is sent. The announcement limit still pushes to a peer that might ignore
// one more IHAVE, and the publisher still pushes to its whole mesh. Requires WithPushPull first.
func WithPushChoice(c PushChoice) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.pushPull == nil {
			return fmt.Errorf("a choice of who gets pushes requires WithPushPull first")
		}
		if c.Wants == nil {
			return fmt.Errorf("a choice of who gets pushes needs a function that knows the peers' wishes")
		}
		gs.pushPull.choice = &c
		return nil
	}
}

// split parts cands, ranked, into the peers that get a push and those that get an announcement. budget
// is what is left of the r pushes.
func (pp *pushPull) split(cands []peer.ID, budget int) (push, announce []peer.ID) {
	c := pp.choice
	if c == nil {
		n := min(budget, len(cands))
		return cands[:n], cands[n:]
	}
	for i, p := range cands {
		wants := c.Wants(p)
		switch {
		case wants && c.All, c.Others && i < budget, wants && !c.Others && len(push) < budget:
			push = append(push, p)
		default:
			announce = append(announce, p)
		}
	}
	return push, announce
}

// pushOrAnnounce splits a relayed message's mesh peers in tosend into those that get it now, which stay
// in tosend, and those that get an IHAVE for it, which it takes out and returns. mesh are the topic's
// mesh peers. Mesh peers without IDONTWANT, and direct and floodsub peers outside the mesh, keep getting
// the message, and take no place in the budget, but for WithPushesCounted. Event loop.
func (gs *GossipSubRouter) pushOrAnnounce(msg *Message, mid string, mesh, tosend map[peer.ID]struct{}) (announce []peer.ID) {
	delete(tosend, msg.ReceivedFrom)
	delete(tosend, msg.GetFrom())

	budget := gs.pushPull.r
	csum := computeChecksum(mid)
	for p := range mesh {
		if _, holds := gs.unwanted[p][csum]; holds {
			budget--
		}
	}
	budget = max(budget, 0)

	cands := make([]peer.ID, 0, len(tosend))
	rank := make(map[peer.ID]uint64, len(tosend))
	for p := range tosend {
		if _, inMesh := mesh[p]; inMesh && gs.feature(GossipSubFeatureIdontwant, gs.peers[p]) && gs.takesAnnouncements(p) {
			cands = append(cands, p)
			rank[p] = pushRank(gs.p.host.ID(), mid, p)
		} else if inMesh && gs.pushPull.countAll {
			budget = max(budget-1, 0)
		}
	}
	if budget >= len(cands) && gs.pushPull.choice == nil {
		return nil
	}
	sort.Slice(cands, func(i, j int) bool {
		if ri, rj := rank[cands[i]], rank[cands[j]]; ri != rj {
			return ri > rj
		}
		return cands[i] > cands[j]
	})
	_, rest := gs.pushPull.split(cands, budget)
	for _, p := range rest {
		if gs.announceLimited(p) {
			gs.announceLimit.pushed.Add(1)
			continue // the peer might ignore the IHAVE: it gets the message
		}
		delete(tosend, p)
		announce = append(announce, p)
	}
	return announce
}

// pushRank scores peer p for a push of mid by router self. It is FNV-1a with the finalizer of splitmix64,
// without which the scores of similar inputs would be correlated.
func pushRank(self peer.ID, mid string, p peer.ID) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(self))
	_, _ = h.Write([]byte(mid))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(p))
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// announceLimit holds WithAnnounceLimit's limit and the IHAVEs sent to each peer.
type announceLimit struct {
	n          int
	anyControl bool // WithAnnounceLimitAnyControl
	sent       map[peer.ID]*sendTimes
	pushed     atomic.Int64
}

// sendTimes holds the times of the last RPCs sent to a peer that count toward its limit, in a ring.
type sendTimes struct {
	at   []time.Time
	next int
}

// WithAnnounceLimit pushes a message in place of announcing it to a mesh peer that was sent n RPCs with
// an IHAVE within the last heartbeat interval, whatever the phase of the peer's own heartbeat. It suits
// peers that count only these RPCs (WithIHaveOnlyLimit), with n their MaxIHaveMessages. Requires
// WithPushPull first.
func WithAnnounceLimit(n int) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.pushPull == nil {
			return fmt.Errorf("an announcement limit requires WithPushPull first")
		}
		if n < 1 {
			return fmt.Errorf("an announcement limit is at least 1, not %d", n)
		}
		gs.announceLimit = &announceLimit{n: n, sent: make(map[peer.ID]*sendTimes)}
		return nil
	}
}

// WithAnnounceLimitAnyControl counts every RPC with a control message toward WithAnnounceLimit's n, and
// not only those with an IHAVE. It suits peers that count that way, as gossipsub routers do without
// WithIHaveOnlyLimit, and peers of which it isn't known. Requires WithAnnounceLimit first.
func WithAnnounceLimitAnyControl() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.announceLimit == nil {
			return fmt.Errorf("counting every control message toward an announcement limit requires WithAnnounceLimit first")
		}
		gs.announceLimit.anyControl = true
		return nil
	}
}

// AnnounceLimitPushes returns how many messages WithAnnounceLimit pushed in place of an IHAVE. ok is
// false without it.
func (p *PubSub) AnnounceLimitPushes() (pushes int64, ok bool) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.announceLimit == nil {
		return 0, false
	}
	return gs.announceLimit.pushed.Load(), true
}

// noteAnnounceSent counts an RPC with ctl toward p's limit, if it carries an IHAVE or every RPC with a
// control message counts. Event loop.
func (gs *GossipSubRouter) noteAnnounceSent(p peer.ID, ctl *pb.ControlMessage) {
	al := gs.announceLimit
	if al == nil || ctl == nil || !al.anyControl && len(ctl.GetIhave()) == 0 {
		return
	}
	t := al.sent[p]
	if t == nil {
		t = &sendTimes{at: make([]time.Time, al.n)}
		al.sent[p] = t
	}
	t.at[t.next] = time.Now()
	t.next = (t.next + 1) % al.n
}

// announceLimited reports whether p might ignore one more IHAVE now: the n-th last RPC with one left
// less than a heartbeat interval ago. Event loop.
func (gs *GossipSubRouter) announceLimited(p peer.ID) bool {
	al := gs.announceLimit
	if al == nil {
		return false
	}
	t := al.sent[p]
	return t != nil && time.Since(t.at[t.next]) < gs.params.HeartbeatInterval
}
