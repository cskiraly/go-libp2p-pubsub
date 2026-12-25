package pubsub

import (
	"fmt"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Push first, then announce.
//
// A message's publisher is its only holder until the first push has arrived. A heartbeat that falls
// inside that time announces the message to peers that lack it. They ask, and the answers share the
// uplink with the pushes that every other node waits for. So how fast a message spreads depends on
// where the publisher's heartbeat falls.
//
// Under WithOwnGossipAfterPush a node leaves its own message out of its heartbeat gossip while a push
// of it waits in a queue or is being written. The first heartbeat after the last push announces it,
// and so do the next ones: it is announced at HistoryGossip heartbeats like any message, only later.
// The wait ends after HistoryLength - HistoryGossip heartbeats at the latest, so a slow peer can't
// keep a message out of gossip. If nothing is pushed, nothing waits. The messages of other publishers
// are not touched.
//
// WithOwnGossipWait replaces that end of the wait. On a slow uplink the pushes can take longer than
// these heartbeats, and the announcement then brings the requests that the rule is there to prevent.
// With it the wait ends after a number of heartbeats of its own, and the message stays in the cache
// until then. The wait can also end once a number of peers have shown that they have the message, by
// an IDONTWANT or an IHAVE for it: from then on the publisher isn't the only node that can answer.

type ownGossip struct {
	pending []ownPending
	// longest and showing are WithOwnGossipWait's: the longest wait in heartbeats (0: the option is
	// off), and the number of peers that end it by showing the message (0: none do).
	longest, showing int
	trace            func(OwnGossipRelease)

	held, late, shown atomic.Int64
}

// ownPending is an own message that isn't announced yet.
type ownPending struct {
	msg        *pb.Message
	mid, topic string
	at         time.Time // when it was published
	heartbeats int       // those that left it out
	shown      map[peer.ID]struct{}
	firstShown time.Duration
}

// OwnGossipRelease describes one own message as its wait ends: its size, the time since it was
// published, the heartbeats that left it out, the peers whose push was still unwritten, the peers
// that had shown the message, and how long after the publication the first of them did (0 if none
// had).
type OwnGossipRelease struct {
	Topic      string
	Size       int
	After      time.Duration
	Heartbeats int
	Unwritten  int
	Shown      int
	FirstShown time.Duration
}

// OwnGossipStat counts what WithOwnGossipAfterPush did at one node. Held counts the (message,
// heartbeat) pairs in which an own message was left out. Late and Shown count the messages announced
// while they were still being pushed: Late because the longest wait was over, Shown because enough
// peers had shown them.
type OwnGossipStat struct {
	Held, Late, Shown int64
}

// WithOwnGossipAfterPush announces the node's own messages in its heartbeat gossip only once its
// pushes of them have been written.
func WithOwnGossipAfterPush() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("own gossip after push requires a gossipsub router")
		}
		gs.ownGossip = &ownGossip{}
		return nil
	}
}

// WithOwnGossipWait ends the wait of WithOwnGossipAfterPush after longest heartbeats, and, if showing
// isn't 0, once that many peers have shown that they have the message. Requires
// WithOwnGossipAfterPush first.
func WithOwnGossipWait(longest, showing int) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.ownGossip == nil {
			return fmt.Errorf("the wait of own gossip requires WithOwnGossipAfterPush first")
		}
		if longest < 1 || showing < 0 {
			return fmt.Errorf("the wait of own gossip takes at least one heartbeat and no negative number of peers, not %d and %d", longest, showing)
		}
		gs.ownGossip.longest, gs.ownGossip.showing = longest, showing
		return nil
	}
}

// WithOwnGossipTrace calls hook, on the router's event loop, for each own message as its wait ends.
// Requires WithOwnGossipAfterPush first.
func WithOwnGossipTrace(hook func(OwnGossipRelease)) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.ownGossip == nil {
			return fmt.Errorf("an own-gossip trace requires WithOwnGossipAfterPush first")
		}
		gs.ownGossip.trace = hook
		return nil
	}
}

// OwnGossipStats returns what WithOwnGossipAfterPush did at this node. ok is false without it.
func (p *PubSub) OwnGossipStats() (s OwnGossipStat, ok bool) {
	gs, isGossip := p.rt.(*GossipSubRouter)
	if !isGossip || gs.ownGossip == nil {
		return s, false
	}
	og := gs.ownGossip
	return OwnGossipStat{Held: og.held.Load(), Late: og.late.Load(), Shown: og.shown.Load()}, true
}

// The functions below run on the router's event loop.

// cacheMessage puts a message in the message cache. Under WithOwnGossipAfterPush an own one goes in
// without being announced yet.
func (gs *GossipSubRouter) cacheMessage(msg *Message) {
	if gs.ownGossip == nil || msg.ReceivedFrom != gs.p.host.ID() {
		gs.mcache.Put(msg)
		return
	}
	gs.mcache.PutQuiet(msg)
	gs.ownGossip.pending = append(gs.ownGossip.pending, ownPending{msg: msg.Message, mid: gs.p.idGen.ID(msg), topic: msg.GetTopic(), at: time.Now()})
}

// ownShown notes that p has mid, if mid is an own message that isn't announced yet.
func (gs *GossipSubRouter) ownShown(p peer.ID, mid string) {
	if gs.ownGossip == nil {
		return
	}
	for i := range gs.ownGossip.pending {
		if o := &gs.ownGossip.pending[i]; o.mid == mid {
			if o.shown == nil {
				o.shown = make(map[peer.ID]struct{})
				o.firstShown = time.Since(o.at)
			}
			o.shown[p] = struct{}{}
			return
		}
	}
}

// ownUnwritten counts, for each message the node still pushes, the peers whose push isn't written.
func (gs *GossipSubRouter) ownUnwritten() map[*pb.Message]int {
	n := make(map[*pb.Message]int)
	for _, q := range gs.p.peers {
		pushing := make(map[*pb.Message]struct{})
		q.unwritten(pushing)
		for m := range pushing {
			n[m]++
		}
	}
	return n
}

// releaseOwnGossip lets this heartbeat announce the own messages whose wait is over: all their pushes
// are written, enough peers have shown them, or the longest wait is reached. The heartbeat calls it
// before it emits its gossip.
func (gs *GossipSubRouter) releaseOwnGossip() {
	og := gs.ownGossip
	if og == nil || len(og.pending) == 0 {
		return
	}
	unwritten := gs.ownUnwritten()
	longest := gs.params.HistoryLength - gs.params.HistoryGossip
	if og.longest > 0 {
		longest = og.longest
	}
	rest := og.pending[:0]
	for _, o := range og.pending {
		n := unwritten[o.msg]
		enough := og.showing > 0 && len(o.shown) >= og.showing
		if n > 0 && !enough && o.heartbeats < longest {
			o.heartbeats++
			og.held.Add(1)
			if og.longest > 0 {
				gs.mcache.Keep(o.mid) // the wait may outlast the cache's history
			}
			rest = append(rest, o)
			continue
		}
		if n > 0 && enough {
			og.shown.Add(1)
		} else if n > 0 {
			og.late.Add(1)
		}
		if og.trace != nil {
			og.trace(OwnGossipRelease{Topic: o.topic, Size: len(o.msg.GetData()), After: time.Since(o.at),
				Heartbeats: o.heartbeats, Unwritten: n, Shown: len(o.shown), FirstShown: o.firstShown})
		}
		gs.mcache.Announce(o.mid)
	}
	clear(og.pending[len(rest):])
	og.pending = rest
}

// unwritten adds the messages this queue still has to push: those that wait in it, and those in the
// RPC its writer took last and hasn't finished. The answers to an IWANT are not pushes.
func (q *rpcQueue) unwritten(into map[*pb.Message]struct{}) {
	q.queueMu.Lock()
	defer q.queueMu.Unlock()
	add := func(rpc *RPC) {
		if rpc == nil || rpc.answer {
			return
		}
		for _, m := range rpc.Publish {
			into[m] = struct{}{}
		}
	}
	add(q.writing)
	for _, rpc := range q.queue.priority {
		add(rpc)
	}
	for _, rpc := range q.queue.normal {
		add(rpc)
	}
}
