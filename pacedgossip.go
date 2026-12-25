package pubsub

import (
	"fmt"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Paced gossip.
//
// Heartbeat gossip leaves in a burst: at every heartbeat a node sends each of max(Dlazy,
// GossipFactor of its peers outside the mesh) an IHAVE of every id in the gossip window at once.
// The IWANTs come back one round trip later, all together, and the answers queue behind one
// another on the uplink. Paced, the heartbeat still picks the peers and the ids, but the IHAVEs
// leave one per tick over the next heartbeat. Ids younger than minAge wait, as the eager push is
// still carrying them. A job not sent within a heartbeat is dropped: the next heartbeat's choice
// replaces it. At its tick a job leaves out the ids its peer has told us it holds (IDONTWANT).
//
// In many topics a node has more jobs than a heartbeat has ticks, and drops the rest.
// WithPacedGossipPeers paces by peer instead: one RPC carries every topic's IHAVE for a peer, as the
// heartbeat's flush does without pacing, and the peers are spread over the ticks of the heartbeat, so
// nothing is dropped.
//
// Both are off by default; without them the heartbeat's gossip leaves as before.

type pacedJob struct {
	p     peer.ID
	topic string
	mids  []string
	at    time.Time
}

type pacedGossip struct {
	tick, minAge time.Duration
	queue        []pacedJob
	born         map[string]time.Time
	started      bool

	byPeer  bool // WithPacedGossipPeers: the queue becomes bundles at the end of the heartbeat
	bundles []pacedBundle

	released, dropped, deferred, emptied atomic.Int64
	rpcs, releasedIDs, droppedIDs        atomic.Int64
}

// pacedBundle is one peer's gossip of one heartbeat, sent in one RPC at the first tick from due on.
type pacedBundle struct {
	p    peer.ID
	jobs []pacedJob
	due  time.Time
}

// WithPacedGossip releases the heartbeat's gossip one IHAVE per tick instead of all at the
// heartbeat, offering only ids at least minAge old.
func WithPacedGossip(tick, minAge time.Duration) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("paced gossip requires a gossipsub router")
		}
		if tick <= 0 || minAge < 0 {
			return fmt.Errorf("paced gossip needs a positive tick and a non-negative minimum age")
		}
		gs.paced = &pacedGossip{tick: tick, minAge: minAge, born: make(map[string]time.Time)}
		return nil
	}
}

// WithPacedGossipPeers paces by peer instead of by (peer, topic). A heartbeat's gossip for one peer
// leaves in one RPC with every topic's IHAVE, and the peers, in random order, are spread evenly over
// the heartbeat's ticks, the first ones at the heartbeat itself. Every peer that the heartbeat chose
// gets its gossip. Requires WithPacedGossip first, without a minimum age, which holds back single
// ids.
func WithPacedGossipPeers() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok || gs.paced == nil {
			return fmt.Errorf("paced gossip by peer requires WithPacedGossip first")
		}
		if gs.paced.minAge > 0 {
			return fmt.Errorf("paced gossip by peer takes no minimum age")
		}
		gs.paced.byPeer = true
		return nil
	}
}

// gossipTo hands one peer's heartbeat IHAVE to the pacer, or, without one, queues it for the
// heartbeat's flush.
func (gs *GossipSubRouter) gossipTo(p peer.ID, topic string, mids []string) {
	if gs.paced == nil {
		gs.enqueueGossip(p, &pb.ControlIHave{TopicID: &topic, MessageIDs: mids})
		return
	}
	gs.paced.queue = append(gs.paced.queue, pacedJob{p: p, topic: topic, mids: append([]string(nil), mids...), at: time.Now()})
	gs.startPacer()
}

// pacedEmission is one topic's heartbeat gossip, held for emitShuffled: the topic and the peers
// that get no IHAVE for it (its mesh or fanout).
type pacedEmission struct {
	topic   string
	exclude map[peer.ID]struct{}
}

// emitShuffled emits the held topics' gossip in a shuffle from the router's source. The pacer sends
// the queue in order, one IHAVE a tick, and drops what is still queued after a heartbeat, so the
// first topics queued are the ones gossiped. Under WithDeterministicRand the heartbeat walks its
// topics sorted, which would give the same topics the pacer's whole heartbeat every time; gossipsub
// walks its maps, whose order changes at every heartbeat. Event loop, at the heartbeat.
func (gs *GossipSubRouter) emitShuffled(held []pacedEmission) {
	fisherYates(gs.rng, len(held), func(i, j int) { held[i], held[j] = held[j], held[i] })
	for _, e := range held {
		gs.emitGossip(e.topic, e.exclude)
	}
}

// pacedBorn stamps an id as it enters the message cache. Event loop.
func (gs *GossipSubRouter) pacedBorn(mid string) {
	if gs.paced != nil {
		if _, ok := gs.paced.born[mid]; !ok {
			gs.paced.born[mid] = time.Now()
		}
	}
}

// startPacer starts the ticker that releases the queue, at the first job.
func (gs *GossipSubRouter) startPacer() {
	pg := gs.paced
	if pg.started {
		return
	}
	pg.started = true
	go func() {
		t := time.NewTicker(pg.tick)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				select {
				case gs.p.eval <- gs.releaseGossip:
				case <-gs.p.ctx.Done():
					return
				}
			case <-gs.p.ctx.Done():
				return
			}
		}
	}()
}

// spreadGossip gives every peer the heartbeat chose its tick, and sends the first tick's gossip. The
// heartbeat calls it once it has handed all its gossip to gossipTo. Event loop.
func (gs *GossipSubRouter) spreadGossip(now time.Time) {
	if gs.paced == nil || !gs.paced.byPeer {
		return
	}
	gs.bundleGossip(now)
	gs.releaseBundles(now)
}

// bundleGossip groups the queued jobs by peer and spreads the peers, in random order, over the
// heartbeat's ticks.
func (gs *GossipSubRouter) bundleGossip(now time.Time) {
	pg := gs.paced
	byPeer := make(map[peer.ID][]pacedJob)
	var peers []peer.ID
	for _, j := range pg.queue {
		if _, ok := byPeer[j.p]; !ok {
			peers = append(peers, j.p)
		}
		byPeer[j.p] = append(byPeer[j.p], j)
	}
	pg.queue = nil
	gs.shufflePeers(peers)
	steps := max(1, int(gs.params.HeartbeatInterval/pg.tick))
	for i, p := range peers {
		step := i * steps / len(peers)
		pg.bundles = append(pg.bundles, pacedBundle{p: p, jobs: byPeer[p], due: now.Add(time.Duration(step) * pg.tick)})
	}
}

// releaseBundles sends the gossip of every peer whose tick has come. A bundle leaves at most one tick
// short of a heartbeat after its ids were chosen, so they are still in the message cache.
func (gs *GossipSubRouter) releaseBundles(now time.Time) {
	pg := gs.paced
	rest := pg.bundles[:0]
	var due []pacedBundle
	for _, b := range pg.bundles {
		if b.due.After(now) {
			rest = append(rest, b)
		} else {
			due = append(due, b)
		}
	}
	clear(pg.bundles[len(rest):])
	pg.bundles = rest
	for _, b := range due {
		if _, ok := gs.peers[b.p]; !ok {
			for _, j := range b.jobs {
				pg.drop(j)
			}
			continue
		}
		if ihave := gs.bundleIHaves(b); len(ihave) > 0 {
			pg.rpcs.Add(1)
			gs.sendRPC(b.p, rpcWithControl(nil, ihave, nil, nil, nil, nil), false)
		}
	}
}

// bundleIHaves is a bundle's IHAVEs, one a topic, without the ids the peer has said it holds.
func (gs *GossipSubRouter) bundleIHaves(b pacedBundle) []*pb.ControlIHave {
	pg := gs.paced
	var ihave []*pb.ControlIHave
	for _, j := range b.jobs {
		mids := make([]string, 0, len(j.mids))
		for _, mid := range j.mids {
			if !gs.heldBy(j.p, mid) {
				mids = append(mids, mid)
			}
		}
		if len(mids) == 0 {
			pg.emptied.Add(1)
			continue
		}
		pg.released.Add(1)
		pg.releasedIDs.Add(int64(len(mids)))
		topic := j.topic
		ihave = append(ihave, &pb.ControlIHave{TopicID: &topic, MessageIDs: mids})
	}
	return ihave
}

// drop counts a job that leaves no gossip.
func (pg *pacedGossip) drop(j pacedJob) {
	pg.dropped.Add(1)
	pg.droppedIDs.Add(int64(len(j.mids)))
}

// releaseGossip runs at every tick. It sends the oldest queued IHAVE that has ids to offer, or, by
// peer, the gossip of the peers whose tick has come. Event loop.
func (gs *GossipSubRouter) releaseGossip() {
	if gs.paced.byPeer {
		gs.releaseBundles(time.Now())
		return
	}
	j, mids, ok := gs.nextPaced(time.Now())
	if !ok {
		return
	}
	gs.paced.released.Add(1)
	gs.paced.rpcs.Add(1)
	gs.paced.releasedIDs.Add(int64(len(mids)))
	topic := j.topic
	gs.sendRPC(j.p, rpcWithControl(nil, []*pb.ControlIHave{{TopicID: &topic, MessageIDs: mids}}, nil, nil, nil, nil), false)
}

// nextPaced takes the next job to release and the ids it may offer now. It drops the jobs older
// than a heartbeat and those to a peer that is gone, and leaves out the ids the peer holds. A job
// with ids that are only too young yet goes to the back of the queue and ends the tick.
func (gs *GossipSubRouter) nextPaced(now time.Time) (pacedJob, []string, bool) {
	pg := gs.paced
	for len(pg.queue) > 0 {
		j := pg.queue[0]
		pg.queue = pg.queue[1:]
		if now.Sub(j.at) >= gs.params.HeartbeatInterval {
			pg.drop(j)
			continue
		}
		if _, ok := gs.peers[j.p]; !ok {
			pg.drop(j)
			continue
		}
		mids := make([]string, 0, len(j.mids))
		young := false
		for _, mid := range j.mids {
			if gs.heldBy(j.p, mid) {
				continue
			}
			if b, ok := pg.born[mid]; ok && now.Sub(b) < pg.minAge {
				young = true
				continue
			}
			mids = append(mids, mid)
		}
		if len(mids) > 0 {
			return j, mids, true
		}
		if young {
			pg.deferred.Add(1)
			pg.queue = append(pg.queue, j)
			return pacedJob{}, nil, false
		}
		pg.emptied.Add(1)
	}
	return pacedJob{}, nil, false
}

// heldBy reports whether p has told us it holds mid (IDONTWANT).
func (gs *GossipSubRouter) heldBy(p peer.ID, mid string) bool {
	_, held := gs.unwanted[p][computeChecksum(mid)]
	return held
}

// sweepPaced forgets the birth stamps older than the message cache keeps ids. Heartbeat.
func (gs *GossipSubRouter) sweepPaced() {
	if gs.paced == nil {
		return
	}
	keep := time.Duration(gs.params.HistoryLength+1) * gs.params.HeartbeatInterval
	now := time.Now()
	for mid, b := range gs.paced.born {
		if now.Sub(b) > keep {
			delete(gs.paced.born, mid)
		}
	}
}

// PacedGossipStat is one node's paced-gossip counters. Released counts the IHAVEs sent, Dropped the
// jobs that were stale or whose peer was gone, Deferred the ticks at which a job with only young ids
// was put back, and Emptied the jobs left with nothing to offer. RPCs counts the RPCs that the
// IHAVEs left in, and ReleasedIDs and DroppedIDs the ids of the jobs released and dropped.
type PacedGossipStat struct {
	Released, Dropped, Deferred, Emptied int64
	RPCs, ReleasedIDs, DroppedIDs        int64
}

// PacedGossipStats reads the counters; ok is false when gossip is not paced. Safe from any
// goroutine.
func (p *PubSub) PacedGossipStats() (PacedGossipStat, bool) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.paced == nil {
		return PacedGossipStat{}, false
	}
	pg := gs.paced
	return PacedGossipStat{
		Released: pg.released.Load(), Dropped: pg.dropped.Load(), Deferred: pg.deferred.Load(), Emptied: pg.emptied.Load(),
		RPCs: pg.rpcs.Load(), ReleasedIDs: pg.releasedIDs.Load(), DroppedIDs: pg.droppedIDs.Load(),
	}, true
}
