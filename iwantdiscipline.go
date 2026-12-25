package pubsub

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Disciplined IWANT, the offer table and the commitment park.
//
// Stock gossipsub asks for a message id again whenever another peer's IHAVE for it arrives while
// an earlier IWANT is still in flight: handleIHave checks only the seen cache, which stays false
// until the message lands. On paths heavy with announcements that is the main source of duplicate
// copies (go-libp2p-pubsub issue #606; PR #625 bounds the asks per id with a budget). The options
// here ask one announcer at a time instead:
//
//   - WithIWantDiscipline lets at most one IWANT per message id out within a window; once the
//     window passes, the next IHAVE may ask again, so a lost answer costs one window and not the
//     message.
//   - WithOfferTable remembers every announcer of an id not yet seen, and one window after each
//     ask re-asks the best announcer not yet tried, so the node does not wait for a new IHAVE
//     that a relay which announces once never sends.
//   - WithIHaveCommitmentPark treats each ask as a promise with its own deadline: a peer that
//     leaves k promises unserved has its announcements ignored for a while.
//
// The rule (one announcer at a time, the next after a timeout, no more asks of a peer that broke
// its promise) is card 5, "Disciplined pulls", of "Informed Diffusion: making home builders
// publish fast" (ethresear.ch topic 26151), which builds on issue #606 and PR #625, the
// one-ask-per-id window of the das-simulator-nim, and the post "EIP-8411: What segmented payload
// diffusion is made of" (ethresear.ch topic 26025). Every option is off by default; without them
// the router behaves as before. WithRequestRules (requestrules.go) refines all three.
//
// All of the state lives on the router's event loop, like every other router map; the timers
// hand their work back to the loop through eval.

// WithIWantDiscipline lets at most one IWANT per message id out within window. The window has to
// cover a round trip and the peer's transmission of what was asked, as any request timeout does;
// a window shorter than that brings the duplicates back.
func WithIWantDiscipline(window time.Duration) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("iwant discipline requires a gossipsub router")
		}
		if window <= 0 {
			return fmt.Errorf("iwant discipline window must be positive")
		}
		gs.iwantWindow = window
		gs.iwantAsked = make(map[string]time.Time)
		return nil
	}
}

// WithIHaveCommitmentPark treats an IHAVE as a binding offer under the IWANT discipline. Each ask
// opens a promise for its (id, peer) pair that falls due promise after the ask. A promise still
// open at its deadline is a break, and a peer with k breaks is parked: the router ignores its
// IHAVEs for ttl. A delivery of the id, from any peer, closes every open promise for it, and a
// disconnect of the peer closes every open promise it has. The promise's deadline is apart from
// the discipline's window, so a short window moves on and asks elsewhere while the slow peer's
// promise still runs to its deadline. A peer's breaks are never forgotten; with k = 1 each break
// parks the peer for ttl from then. Parking gates the asks only: pushes, scores and everything else
// about the peer are untouched.
//
// breaks and parks, when not nil, count the breaks and the parks the node makes (a park of a
// peer whose earlier park is still on record is not counted again). Requires
// WithIWantDiscipline first.
func WithIHaveCommitmentPark(k int, promise, ttl time.Duration, breaks, parks *atomic.Int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("commitment park requires a gossipsub router")
		}
		if gs.iwantAsked == nil {
			return fmt.Errorf("commitment park requires WithIWantDiscipline first")
		}
		if k < 1 || ttl <= 0 || promise <= 0 {
			return fmt.Errorf("commitment park needs k >= 1, a positive ttl, and a positive promise")
		}
		gs.parkPromise = promise
		gs.iwantPromised = make(map[string]map[peer.ID]time.Time)
		gs.parkBreaks = make(map[peer.ID]int)
		gs.parkedUntil = make(map[peer.ID]time.Time)
		gs.parkK = k
		gs.parkTTL = ttl
		gs.parkBreaksCtr = breaks
		gs.parksCtr = parks
		return nil
	}
}

// WithOfferTable makes the IWANT discipline remember every announcement instead of dropping the
// ones it cannot act on. Announcers of an id not yet seen go into a table with the time of their
// last IHAVE; every ask the discipline lets out arms a timer one window later, which asks the best
// announcer in the table not yet tried for the id, or, once all were tried, the one tried longest
// ago. Parked peers are passed over. A delivery of the id clears it from the table, entries older
// than offerTTL age out at the heartbeat, and a peer's entries go when it disconnects. A relay
// announces an id once, so a node that forgot the announcements it could not act on would have to
// wait for a heartbeat's gossip.
//
// retries, when not nil, counts the asks the timers send. An ask that goes out for another reason, at
// an announcement or at the heartbeat, is not counted. Requires WithIWantDiscipline first.
func WithOfferTable(retries *atomic.Int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("offer table requires a gossipsub router")
		}
		if gs.iwantAsked == nil {
			return fmt.Errorf("offer table requires WithIWantDiscipline first")
		}
		gs.offerTable = make(map[string]map[peer.ID]time.Time)
		gs.offerTried = make(map[string]map[peer.ID]time.Time)
		gs.offerTopic = make(map[string]string)
		gs.offerByPeer = make(map[peer.ID]int)
		gs.offerRetryCtr = retries
		return nil
	}
}

// OfferOutcome is what the offer table did with an announcement of an id by a peer it had not
// yet recorded for that id.
type OfferOutcome int

const (
	// OfferRecorded: the table recorded the announcer for the id.
	OfferRecorded OfferOutcome = iota
	// OfferRefusedPeerBound: the table refused it, as the peer is at its bound of undelivered
	// ids (OfferPerPeer, or WithOfferPeerBound's).
	OfferRefusedPeerBound
	// OfferRefusedIDBound: the table refused it, as the id already has OfferPerID announcers.
	OfferRefusedIDBound
)

// WithOfferOutcomes hands hook what the offer table does with each announcement of an id by a
// peer it has not recorded for that id: recorded, or refused at one of the table's two bounds. It
// only reports: the table does the same with or without it. A pair is reported as recorded each
// time the table records it: once while the table holds it (an announcement that only refreshes
// it is not reported), and again if it is announced after the table dropped it. A refused pair
// stays unrecorded, so each further announcement of it while the bound holds is reported again:
// the refusals count announcements, not pairs. The hook runs on the router's event loop and must
// not block. Requires WithOfferTable first.
func WithOfferOutcomes(hook func(mid string, o OfferOutcome)) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("offer outcomes require a gossipsub router")
		}
		if gs.offerTable == nil {
			return fmt.Errorf("offer outcomes require WithOfferTable first")
		}
		gs.offerOutcome = hook
		return nil
	}
}

// WithOfferPeerBound sets the offer table's per-peer bound, the number of undelivered ids the
// table records one peer for, in place of OfferPerPeer. A peer at its bound isn't asked for further
// ids that it announces. Requires WithOfferTable first.
func WithOfferPeerBound(n int) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("offer peer bound requires a gossipsub router")
		}
		if gs.offerTable == nil {
			return fmt.Errorf("offer peer bound requires WithOfferTable first")
		}
		if n <= 0 {
			return fmt.Errorf("offer peer bound %d: want at least 1", n)
		}
		gs.offerPeerBound = n
		return nil
	}
}

// WithoutOfferIDBound lets the offer table keep every announcer of an id, in place of the first
// OfferPerID. The table records a peer at most once per id, so the bound per peer still bounds the
// table. Requires WithOfferTable first.
func WithoutOfferIDBound() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("an offer table without the bound per id requires a gossipsub router")
		}
		if gs.offerTable == nil {
			return fmt.Errorf("an offer table without the bound per id requires WithOfferTable first")
		}
		gs.offerNoIDBound = true
		return nil
	}
}

// The offer table's bounds. A peer at its bound of undelivered ids is not recorded for more, nor
// asked for them when it announces them (in a node built for production that refusal is what a score
// would count: 70 peers of 256 entries are about 1 MB at worst), and an id keeps at most OfferPerID
// announcers. Entries also age out after offerTTL, swept at the heartbeat, so ids that are never
// delivered can't pile up and blind the table to honest offers.
const (
	// OfferPerPeer is the default per-peer bound (WithOfferPeerBound replaces it).
	OfferPerPeer = 256
	// OfferPerID is the most announcers the table records for one id (WithoutOfferIDBound lifts it).
	OfferPerID = 16
	offerTTL   = 30 * time.Second
	// offerRetryLag is how long after the window an ask's retry timer fires.
	offerRetryLag = 5 * time.Millisecond
)

// handleIHaveDisciplined is handleIHave's ask decision under WithIWantDiscipline, after the
// score, park and flood checks: it records each announced id in the offer table, and asks for at
// most the peer's IHAVE length allowance of them, in a random order, each only if the discipline
// lets an ask for it out now. The order is drawn before the discipline is consulted, because the
// discipline records an ask as it lets it out: drawing the ids to send after it would leave ids
// recorded as asked that no IWANT carried.
func (gs *GossipSubRouter) handleIHaveDisciplined(p peer.ID, ctl *pb.ControlMessage) []*pb.ControlIWant {
	iwant := make(map[string]struct{})
	candidates := make([]string, 0, 32)
	for _, ihave := range ctl.GetIhave() {
		topic := ihave.GetTopicID()
		if _, ok := gs.mesh[topic]; !ok {
			continue
		}
		if !gs.p.peerFilter(p, topic) {
			continue
		}
		for msgIdx, mid := range ihave.GetMessageIDs() {
			// prevent remote peer from sending too many msg_ids on a single IHAVE message
			if msgIdx >= gs.params.MaxIHaveLength {
				gs.logger.Debug("IHAVE: peer has sent IHAVE on topic with too many messages; ignoring remaining msgs", "peer", p, "topic", topic, "messageCount", len(ihave.MessageIDs))
				break
			}
			gs.ownShown(p, mid)
			if gs.p.seenMessage(mid) {
				continue
			}
			if !gs.recordOffer(mid, topic, p) {
				continue
			}
			if gs.keepsParkedOffers() && gs.peerParked(p) {
				// The offer is stored. The peer is asked now only if no request for the id is
				// out and no other peer offers it.
				gs.reqRules.parkedKept.Add(1)
				gs.retryOfferedPull(mid)
				continue
			}
			if _, dup := iwant[mid]; dup {
				continue
			}
			iwant[mid] = struct{}{}
			candidates = append(candidates, mid)
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	allowance := gs.params.MaxIHaveLength - gs.iasked[p]
	if allowance <= 0 {
		gs.waitForLimit(candidates...)
		return nil
	}
	gs.shuffleStrings(candidates)
	iwantlst := make([]string, 0, min(len(candidates), allowance))
	for i, mid := range candidates {
		if len(iwantlst) >= allowance {
			gs.waitForLimit(candidates[i:]...)
			break
		}
		if !gs.iwantAllowed(mid, p) {
			continue
		}
		iwantlst = append(iwantlst, mid)
	}
	if len(iwantlst) == 0 {
		return nil
	}

	gs.logger.Debug("IHAVE: Asking for messages from peer", "asking", len(iwantlst), "candidates", len(candidates), "peer", p)
	gs.iasked[p] += len(iwantlst)
	gs.gossipTracer.AddPromise(p, iwantlst)
	return []*pb.ControlIWant{{MessageIDs: iwantlst}}
}

// iwantAllowed reports whether an IWANT for mid may go to from now, and records the ask if so:
// its time, the try in the offer table with its retry timer, and the promise with its deadline.
func (gs *GossipSubRouter) iwantAllowed(mid string, from peer.ID) bool {
	if gs.iwantAsked == nil {
		return true
	}
	if at, ok := gs.iwantAsked[mid]; ok && time.Since(at) < gs.iwantWindowOf(mid) {
		return false
	}
	now := time.Now()
	gs.iwantAsked[mid] = now
	gs.noteRequest(mid, from)
	if gs.offerTable != nil {
		tried := gs.offerTried[mid]
		if tried == nil {
			tried = make(map[peer.ID]time.Time)
			gs.offerTried[mid] = tried
		}
		tried[from] = now
		m := mid
		time.AfterFunc(gs.iwantWindowOf(mid)+offerRetryLag, func() {
			select {
			case gs.p.eval <- func() { gs.windowEnded(m, from) }:
			case <-gs.p.ctx.Done():
			}
		})
	}
	if gs.iwantPromised != nil {
		// The promise is per (id, peer) and outlives the discipline's move to another
		// announcer, so a short window asks elsewhere while the slow peer's own deadline still
		// runs. A delivery of the id from anyone closes every open promise for it.
		peers := gs.iwantPromised[mid]
		if peers == nil {
			peers = make(map[peer.ID]time.Time)
			gs.iwantPromised[mid] = peers
		}
		// A new ask of a peer whose promise for this id is still open keeps the earlier
		// deadline: if each new ask moved it, a silent sole announcer asked every window would
		// never be judged.
		if _, open := peers[from]; open {
			return true
		}
		peers[from] = now
		m, f := mid, from
		time.AfterFunc(gs.promiseWait(mid), func() {
			select {
			case gs.p.eval <- func() { gs.promiseDue(m, f, now) }:
			case <-gs.p.ctx.Done():
			}
		})
	}
	return true
}

// iwantWindowOf is how long mid's current ask keeps other asks for it back: the window that
// WithRequestRules measured for the asked peer, or the discipline's.
func (gs *GossipSubRouter) iwantWindowOf(mid string) time.Duration {
	if w, ok := gs.iwantMeasured[mid]; ok {
		return w
	}
	return gs.iwantWindow
}

// promiseDue runs on the event loop at a promise's deadline. A promise already closed (the id was
// delivered, or the peer disconnected) or made again (a newer ask of the same peer) is not charged; one still open is a
// break, charged to the asked peer. If the ask is still the id's current one, its slot is freed,
// so the next IHAVE may ask at once.
func (gs *GossipSubRouter) promiseDue(mid string, from peer.ID, askedAt time.Time) {
	if gs.iwantPromised == nil {
		return
	}
	if at, open := gs.iwantPromised[mid][from]; !open || !at.Equal(askedAt) {
		return
	}
	gs.notePromiseBreak(mid, from)
	if at, ok := gs.iwantAsked[mid]; ok && at.Equal(askedAt) {
		delete(gs.iwantAsked, mid)
	}
}

// notePromiseBreak charges peer p with an unserved ask of mid, and parks it once its breaks
// reach parkK.
func (gs *GossipSubRouter) notePromiseBreak(mid string, p peer.ID) {
	if peers := gs.iwantPromised[mid]; peers != nil {
		delete(peers, p)
		if len(peers) == 0 {
			delete(gs.iwantPromised, mid)
		}
	}
	if gs.parkBreaksCtr != nil {
		gs.parkBreaksCtr.Add(1)
	}
	gs.parkBreaks[p]++
	if gs.parkBreaks[p] >= gs.parkK {
		if _, already := gs.parkedUntil[p]; !already && gs.parksCtr != nil {
			gs.parksCtr.Add(1)
		}
		gs.parkedUntil[p] = time.Now().Add(gs.parkTTL)
	}
}

// forgetPromises drops the open promises of a peer that disconnected, as it can't keep them any more.
// Their timers find them closed, and an ask after the peer is back opens a promise with a deadline of
// its own. The peer's breaks and its park stay, so reconnecting doesn't lift a park.
func (gs *GossipSubRouter) forgetPromises(p peer.ID) {
	for mid, peers := range gs.iwantPromised {
		delete(peers, p)
		if len(peers) == 0 {
			delete(gs.iwantPromised, mid)
		}
	}
}

// peerParked reports whether p's announcements are ignored now. An expired park is cleared when
// it is next looked at.
func (gs *GossipSubRouter) peerParked(p peer.ID) bool {
	if gs.parkedUntil == nil {
		return false
	}
	until, ok := gs.parkedUntil[p]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(gs.parkedUntil, p)
		return false
	}
	return true
}

// iwantDelivered runs as a message reaches Preprocess. The delivery keeps every open promise for
// the id, so none of them is charged when its deadline comes, and the offer table forgets the id.
// The id's ask record stays until its window passes: the discipline doesn't need it cleared, as
// the seen cache stops any further ask.
func (gs *GossipSubRouter) iwantDelivered(mid string) {
	if gs.iwantPromised != nil {
		delete(gs.iwantPromised, mid)
	}
	gs.clearOffers(mid)
}

// clearIWantAsked forgets the asks whose window has passed, and sweeps the offer table; called
// from the heartbeat. An open promise of an ask it forgets keeps running to its own deadline.
func (gs *GossipSubRouter) clearIWantAsked() {
	if gs.iwantAsked == nil {
		return
	}
	for mid, at := range gs.iwantAsked {
		if time.Since(at) >= gs.iwantWindowOf(mid) {
			delete(gs.iwantAsked, mid)
		}
	}
	// A measured window goes with its ask, however the ask ended.
	for mid := range gs.iwantMeasured {
		if _, asked := gs.iwantAsked[mid]; !asked {
			delete(gs.iwantMeasured, mid)
		}
	}
	gs.sweepOffers()
}

// offerAtPeerBound reports whether p is at its bound of recorded ids.
func (gs *GossipSubRouter) offerAtPeerBound(p peer.ID) bool {
	bound := OfferPerPeer
	if gs.offerPeerBound > 0 {
		bound = gs.offerPeerBound
	}
	return gs.offerByPeer[p] >= bound
}

// offerCount adds d (1 or -1) to p's count of recorded ids. The count never goes below zero.
func (gs *GossipSubRouter) offerCount(p peer.ID, d int) {
	if d < 0 && gs.offerByPeer[p] <= 0 {
		return
	}
	gs.offerByPeer[p] += d
}

// recordOffer notes that peer p announced mid, an id of topic not yet seen, and when. The entry
// stays until the id is delivered or the entry ages out, and a new announcement renews it. It
// reports whether p may be asked for mid because of this announcement. That is not so if p is at its
// bound and the table refuses the pair: what the router keeps about an ask goes with the id's
// entry, so without an entry it would stay forever. An id that has too many announcers has one, and
// p may be asked for it.
func (gs *GossipSubRouter) recordOffer(mid, topic string, p peer.ID) bool {
	if gs.offerTable == nil {
		return true
	}
	peers := gs.offerTable[mid]
	if _, known := peers[p]; known {
		peers[p] = time.Now()
		return true
	}
	if gs.offerAtPeerBound(p) {
		gs.noteOfferOutcome(mid, OfferRefusedPeerBound)
		return false
	}
	if peers == nil {
		peers = make(map[peer.ID]time.Time)
		gs.offerTable[mid] = peers
		gs.offerTopic[mid] = topic
	} else if len(peers) >= OfferPerID && !gs.offerNoIDBound {
		if !gs.replaceFailed(mid, p) {
			gs.noteOfferOutcome(mid, OfferRefusedIDBound)
			return true
		}
	}
	gs.offerCount(p, 1)
	gs.reqOrder.announced(mid)
	gs.noteOfferOutcome(mid, OfferRecorded)
	peers[p] = time.Now()
	return true
}

// noteOfferOutcome hands the hook, if one is set, what became of a new pair.
func (gs *GossipSubRouter) noteOfferOutcome(mid string, o OfferOutcome) {
	if gs.offerOutcome != nil {
		gs.offerOutcome(mid, o)
	}
}

// clearOffers forgets an id: delivered, or with no announcer left.
func (gs *GossipSubRouter) clearOffers(mid string) {
	if gs.offerTable == nil {
		return
	}
	for p := range gs.offerTable[mid] {
		gs.offerCount(p, -1)
	}
	delete(gs.offerTable, mid)
	delete(gs.offerTried, mid)
	delete(gs.offerTopic, mid)
	gs.reqOrder.forget(mid)
}

// forgetOffers drops the offers of a peer that disconnected, with or without WithRequestRules. A retry
// that asked it would send nothing, and would open a promise that the peer can't keep.
func (gs *GossipSubRouter) forgetOffers(p peer.ID) {
	for mid, offers := range gs.offerTable {
		if _, ok := offers[p]; !ok {
			continue
		}
		delete(offers, p)
		gs.offerCount(p, -1)
		if gs.reqRules != nil {
			gs.reqRules.goneOffers.Add(1)
		}
		if len(offers) == 0 {
			gs.clearOffers(mid)
		}
	}
}

// sweepOffers ages out the entries older than offerTTL; called from the heartbeat.
func (gs *GossipSubRouter) sweepOffers() {
	if gs.offerTable == nil {
		return
	}
	for mid, peers := range gs.offerTable {
		for p, at := range peers {
			if time.Since(at) >= offerTTL {
				delete(peers, p)
				gs.offerCount(p, -1)
			}
		}
		if len(peers) == 0 {
			gs.clearOffers(mid)
		}
	}
}

// retryOfferedPull asks one of mid's announcers (pickOffer) if the id is still missing and no ask for
// it is in flight, and reports whether it did. The ask goes out on its own. It runs on the event loop
// one window (and offerRetryLag) after an ask was let out, and under WithRequestRules also when a
// parked peer announces the id and at the heartbeat after a limit stopped an ask.
func (gs *GossipSubRouter) retryOfferedPull(mid string) (asked bool) {
	if gs.offerTable == nil {
		return false
	}
	if gs.p.seenMessage(mid) {
		gs.clearOffers(mid)
		return false
	}
	if at, ok := gs.iwantAsked[mid]; ok && time.Since(at) < gs.iwantWindowOf(mid) {
		return false // an ask is in flight; its own retry timer will fire
	}
	pick, ok := gs.pickOffer(mid)
	if !ok {
		return false
	}
	gs.gossipTracer.AddPromise(pick, []string{mid})
	gs.sendRPC(pick, rpcWithControl(nil, nil, []*pb.ControlIWant{{MessageIDs: []string{mid}}}, nil, nil, nil), false)
	return true
}

// pickOffer chooses which announcer of mid to ask next, and records the ask: the first not yet
// tried, with the announcers in the order of their peer ids (or as WithFailedPeersLast draws it),
// else the one tried longest ago. The ask counts toward the peer's IHAVE length allowance. A parked peer is passed over; under
// WithRequestRules' ParkedOffers it is asked when no other peer is left, and under RetryChecks a
// peer that may not be asked now is passed over too.
func (gs *GossipSubRouter) pickOffer(mid string) (pick peer.ID, ok bool) {
	offers := gs.offerTable[mid]
	if len(offers) == 0 {
		return "", false
	}
	cands := make([]peer.ID, 0, len(offers))
	var parked []peer.ID
	stopped := false // by the limit on the ids asked of a peer in a heartbeat
	for p := range offers {
		isParked := gs.peerParked(p)
		if isParked && !gs.keepsParkedOffers() {
			continue
		}
		if ok, limited := gs.mayRetry(p); !ok {
			stopped = stopped || limited
			continue
		}
		if isParked {
			parked = append(parked, p)
			continue
		}
		cands = append(cands, p)
	}
	fromParked := len(cands) == 0 && len(parked) > 0
	if fromParked {
		cands = parked
	}
	if len(cands) == 0 {
		if stopped {
			gs.waitForLimit(mid)
		}
		return "", false
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i] < cands[j] })
	tried := gs.offerTried[mid]
	untried := make([]peer.ID, 0, len(cands))
	var oldest time.Time
	for _, p := range cands {
		t, was := tried[p]
		if !was {
			untried = append(untried, p)
			continue
		}
		if pick == "" || t.Before(oldest) {
			pick, oldest = p, t
		}
	}
	if len(untried) > 0 {
		pick = gs.chooseOffer(mid, untried)
	}
	if !gs.iwantAllowed(mid, pick) {
		return "", false
	}
	if fromParked {
		gs.reqRules.parkedAsked.Add(1)
	}
	gs.iasked[pick]++
	return pick, true
}
