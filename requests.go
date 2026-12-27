package pubsub

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// requestTracker stores which peers offer the messages that the router still needs, so that it can
// request each message from one of them at a time. An offer is an announcement (IHAVE) of one message
// by one peer.
//
// The router picks the peers and sends the requests on its event loop (requestMessages). As a tracer,
// the requestTracker sees when a request leaves the send queue, when it is dropped, and when a message
// needs no more requests.
type requestTracker struct {
	noopRawTracer
	gs *GossipSubRouter

	sync.Mutex
	messages map[string]*neededMessage
	// number of offers stored for each peer
	offers map[peer.ID]int
	// peers whose full send queue dropped a request since the last heartbeat
	full map[peer.ID]struct{}
	// time of the last answer of each peer
	answered map[peer.ID]time.Time
	// peers that have answered nothing since a request, with a message that they owe
	parked map[peer.ID]string
}

// neededMessage is a message that the router doesn't have, by what it knows of it.
type neededMessage struct {
	offers map[peer.ID]*offer

	// The last request: the peer that it went to, and when its window ends. The window starts once the
	// request is sent, so windowEnd is zero while the request waits in the send queue.
	asked     peer.ID
	windowEnd time.Time

	// the copies that have arrived and whose validation isn't over
	copies map[*Message]struct{}
	// peers that were told IDONTWANT when a copy arrived, and may not answer a request any more
	declined map[peer.ID]struct{}
}

type offer struct {
	topic     string
	announced time.Time // the last IHAVE
	requests  int       // number of requests that the peer counts
	requested time.Time // the last one, or zero
}

// requested returns whether a request for the message is open.
func (m *neededMessage) requested(now time.Time) bool {
	return m.asked != "" && (m.windowEnd.IsZero() || now.Before(m.windowEnd))
}

func newRequestTracker(gs *GossipSubRouter) *requestTracker {
	return &requestTracker{
		gs:       gs,
		messages: make(map[string]*neededMessage),
		offers:   make(map[peer.ID]int),
		full:     make(map[peer.ID]struct{}),
		answered: make(map[peer.ID]time.Time),
		parked:   make(map[peer.ID]string),
	}
}

// addOffer stores that p announced a message, or renews its earlier offer.
func (rt *requestTracker) addOffer(p peer.ID, topic, mid string) {
	if rt == nil {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	m, ok := rt.messages[mid]
	if ok {
		if o, ok := m.offers[p]; ok {
			o.topic, o.announced = topic, time.Now()
			return
		}
	}
	if rt.offers[p] >= rt.gs.params.MaxOffersPerPeer {
		return
	}
	if !ok {
		m = rt.addMessage(mid)
	}
	m.offers[p] = &offer{topic: topic, announced: time.Now()}
	rt.offers[p]++
}

// offerTTL returns the time after which an offer is no longer used.
func (rt *requestTracker) offerTTL() time.Duration {
	params := &rt.gs.params
	return min(params.OfferTTL, time.Duration(params.HistoryLength)*params.HeartbeatInterval)
}

func (rt *requestTracker) addMessage(mid string) *neededMessage {
	m := &neededMessage{offers: make(map[peer.ID]*offer)}
	rt.messages[mid] = m
	return m
}

// arrived notes that copies of messages have arrived, which are validated next. The router requests a
// message again only if it loses the copy before validation has accepted, rejected or ignored it.
func (rt *requestTracker) arrived(msgs []*Message) {
	if rt == nil {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	for _, msg := range msgs {
		mid := rt.gs.p.idGen.ID(msg)
		m, ok := rt.messages[mid]
		if !ok {
			m = rt.addMessage(mid)
		}
		if m.copies == nil {
			m.copies = make(map[*Message]struct{})
		}
		m.copies[msg] = struct{}{}
		rt.noteAnswer(msg)
	}
}

// noteAnswer ends the parking of the peer that sent the message, if the message was requested from it.
func (rt *requestTracker) noteAnswer(msg *Message) {
	mid, p := rt.gs.p.idGen.ID(msg), msg.ReceivedFrom
	requested := rt.parked[p] == mid
	if m, ok := rt.messages[mid]; ok && m.offers[p] != nil && !m.offers[p].requested.IsZero() {
		requested = true
	}
	if requested {
		rt.answered[p] = time.Now()
		delete(rt.parked, p)
	}
}

// parkSilentPeer parks the peer that the message was requested from last, if it has answered nothing
// since. The request window is over, and the message is still missing.
func (rt *requestTracker) parkSilentPeer(mid string, m *neededMessage) {
	p := m.asked
	o, ok := m.offers[p]
	if !ok {
		return
	}
	if _, declined := m.declined[p]; !declined && !rt.answered[p].After(o.requested) {
		rt.parked[p] = mid
	}
}

// sentIDontWant notes that p was told that the router doesn't want the messages.
func (rt *requestTracker) sentIDontWant(p peer.ID, mids []string) {
	if rt == nil {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	for _, mid := range mids {
		if m, ok := rt.messages[mid]; ok {
			if m.declined == nil {
				m.declined = make(map[peer.ID]struct{})
			}
			m.declined[p] = struct{}{}
		}
	}
}

func (rt *requestTracker) dropOffer(m *neededMessage, p peer.ID) {
	delete(m.offers, p)
	rt.offers[p]--
	if rt.offers[p] == 0 {
		delete(rt.offers, p)
	}
}

// requestMessages requests each of the messages from one peer that offers it, unless a request for it
// is open. The requests to one peer go out in one RPC. Only called from the event loop.
func (gs *GossipSubRouter) requestMessages(mids []string) {
	if len(mids) == 0 {
		return
	}

	// a limit can stop some of the requests: don't favor any message
	shuffleStrings(mids)

	requests := make(map[peer.ID][]string)
	for _, mid := range mids {
		if p, ok := gs.requests.next(mid); ok {
			requests[p] = append(requests[p], mid)
		}
	}

	for p, mids := range requests {
		iwant := []*pb.ControlIWant{{MessageIDs: mids}}
		gs.sendRPC(p, rpcWithControl(nil, nil, iwant, nil, nil, nil), false)
	}
}

// next chooses the peer that the message is requested from now, and records the request. It returns
// false if there is nothing to request, or nobody to request it from.
func (rt *requestTracker) next(mid string) (peer.ID, bool) {
	gs := rt.gs

	rt.Lock()
	defer rt.Unlock()

	now := time.Now()
	m, ok := rt.messages[mid]
	if !ok || m.requested(now) || len(m.copies) > 0 || gs.p.deliveredMessages.Has(mid) {
		return "", false
	}
	rt.parkSilentPeer(mid, m)

	// Peers that were told IDONTWANT come last, and before them those that are parked. Among the
	// others, those that weren't asked yet come first, then the one asked longest ago. Among equal
	// peers the order is random: if all routers preferred the same peers, these would get most of the
	// requests.
	peers := slices.Collect(maps.Keys(m.offers))
	shufflePeers(peers)
	slices.SortFunc(peers, func(a, b peer.ID) int {
		return cmp.Or(
			compareMembership(m.declined, a, b),
			compareMembership(rt.parked, a, b),
			m.offers[a].requested.Compare(m.offers[b].requested),
		)
	})

	for _, p := range peers {
		o := m.offers[p]
		_, joined := gs.mesh[o.topic]
		_, connected := gs.peers[p] // false while the outbound stream isn't open yet
		_, full := rt.full[p]
		if !joined || !connected || full ||
			now.Sub(o.announced) >= rt.offerTTL() ||
			o.requests >= gs.params.GossipRetransmission || // the peer would ignore the request
			gs.iasked[p] >= gs.params.MaxIHaveLength ||
			gs.score.Score(p) < gs.gossipThreshold {
			continue
		}
		gs.iasked[p]++
		m.asked, m.windowEnd = p, time.Time{}
		return p, true
	}
	return "", false
}

// compareMembership orders the peers that aren't in the map before those that are.
func compareMembership[V any](peers map[peer.ID]V, a, b peer.ID) int {
	_, inA := peers[a]
	_, inB := peers[b]
	switch {
	case inA == inB:
		return 0
	case inB:
		return -1
	default:
		return 1
	}
}

// expireOffers drops the old offers, and returns the messages that are left. The heartbeat requests
// those for which no request is open, because a limit that stopped a request may have been reset.
func (rt *requestTracker) expireOffers() []string {
	if rt == nil {
		return nil
	}

	rt.Lock()
	defer rt.Unlock()

	clear(rt.full)

	now := time.Now()
	ttl := rt.offerTTL()
	mids := make([]string, 0, len(rt.messages))
	for mid, m := range rt.messages {
		for p, o := range m.offers {
			if now.Sub(o.announced) >= ttl {
				rt.dropOffer(m, p)
			}
		}
		if rt.gs.p.deliveredMessages.Has(mid) { // published by the router itself
			rt.drop(mid, m)
			continue
		}
		if len(m.offers) == 0 && !m.requested(now) && len(m.copies) == 0 {
			delete(rt.messages, mid)
			continue
		}
		mids = append(mids, mid)
	}
	return mids
}

// queuedRequests calls f for each message that rpc requests from p, and returns their IDs. The rpc has
// just left the send queue, or didn't get into it.
func (rt *requestTracker) queuedRequests(rpc *RPC, p peer.ID, f func(m *neededMessage)) []string {
	var mids []string
	for _, iwant := range rpc.GetControl().GetIwant() {
		for _, mid := range iwant.GetMessageIDs() {
			if m, ok := rt.messages[mid]; ok && m.asked == p && m.windowEnd.IsZero() {
				f(m)
				mids = append(mids, mid)
			}
		}
	}
	return mids
}

// requestAfter calls requestMessages after d.
func (rt *requestTracker) requestAfter(d time.Duration, mids []string) {
	if len(mids) == 0 {
		return
	}
	rt.gs.runAfter(d, func() { rt.gs.requestMessages(mids) })
}

var _ RawTracer = (*requestTracker)(nil)

// SendRPCCompleted starts the window of the requests in the RPC. From now on the peer can answer, so its
// promise counts too.
func (rt *requestTracker) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	rt.Lock()
	defer rt.Unlock()

	now := time.Now()
	window := rt.gs.params.IWantWindow
	mids := rt.queuedRequests(rpc, p, func(m *neededMessage) {
		m.windowEnd = now.Add(window)
		if o, ok := m.offers[p]; ok {
			o.requested = now
			// A peer that was told IDONTWANT doesn't count the requests that it ignores.
			if _, declined := m.declined[p]; !declined {
				o.requests++
			}
		}
	})
	if len(mids) > 0 {
		rt.gs.gossipTracer.AddPromise(p, mids)
		rt.requestAfter(window, mids)
	}
}

// DropRPC turns to the other offers for the messages that the RPC requested.
func (rt *requestTracker) DropRPC(rpc *RPC, p peer.ID) {
	rt.Lock()
	defer rt.Unlock()

	mids := rt.queuedRequests(rpc, p, func(m *neededMessage) { m.asked = "" })
	if len(mids) > 0 {
		rt.full[p] = struct{}{}
		rt.requestAfter(0, mids)
	}
}

// OnClosedOutboundStream drops the offers of a peer that is gone, and ends the requests to it.
func (rt *requestTracker) OnClosedOutboundStream(p peer.ID) {
	rt.Lock()
	defer rt.Unlock()

	var mids []string
	for mid, m := range rt.messages {
		if _, ok := m.offers[p]; ok {
			rt.dropOffer(m, p)
		}
		delete(m.declined, p)
		if m.asked == p {
			m.asked = ""
			mids = append(mids, mid)
		}
	}
	delete(rt.full, p)
	delete(rt.answered, p)
	delete(rt.parked, p)
	rt.requestAfter(0, mids)
}

// DeliverMessage drops the offers of a message that was accepted.
func (rt *requestTracker) DeliverMessage(msg *Message) {
	rt.forget(msg)
}

// RejectMessage drops the offers of a message that validation has rejected or ignored. If the copy was
// lost before a verdict, or if its signature is wrong, another copy can still be valid: the message is
// requested again.
func (rt *requestTracker) RejectMessage(msg *Message, reason string) {
	switch reason {
	case RejectValidationFailed, RejectValidationIgnored:
		rt.forget(msg)
	case RejectValidationQueueFull, RejectValidationThrottled, RejectInvalidSignature:
		rt.copyDone(msg)
	}
}

// DuplicateMessage takes note of a late answer. It is called for a copy too that another one has
// overtaken on the way to validation.
func (rt *requestTracker) DuplicateMessage(msg *Message) {
	rt.copyDone(msg)

	rt.Lock()
	defer rt.Unlock()
	rt.noteAnswer(msg)
}

// copyDone notes that validation won't tell anything about the message from this copy. If it was the last
// one, the message is requested again.
func (rt *requestTracker) copyDone(msg *Message) {
	mid := rt.gs.p.idGen.ID(msg)

	rt.Lock()
	defer rt.Unlock()

	if m, ok := rt.messages[mid]; ok {
		delete(m.copies, msg)
		if len(m.copies) == 0 {
			rt.requestAfter(0, []string{mid})
		}
	}
}

func (rt *requestTracker) forget(msg *Message) {
	mid := rt.gs.p.idGen.ID(msg)

	rt.Lock()
	defer rt.Unlock()

	if m, ok := rt.messages[mid]; ok {
		rt.drop(mid, m)
	}
}

func (rt *requestTracker) drop(mid string, m *neededMessage) {
	for p := range m.offers {
		rt.dropOffer(m, p)
	}
	delete(rt.messages, mid)
}
