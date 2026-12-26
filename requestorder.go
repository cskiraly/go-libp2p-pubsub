package pubsub

import (
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Whom a missing message is requested from next.
//
// Several peers may offer the same missing id, and the router asks one at a time. Without
// WithRequestOrder a retry takes the first announcer in peer-id order that was not asked yet. That
// order sends every router's retries to the same few peers, and it doesn't use what the router has
// seen of its peers. With the option the router takes one of the announcers not asked yet, by one of
// three orders (RequestOrder).
//
// With RequestFailedLast a peer fails when the window of a request to it ends and it has answered
// nothing since that request, whoever delivers the message meanwhile. Its next answer to any request
// ends the failure.
//
// The first request for an id still goes to its first announcer at once, and the peers asked already
// still come last, the least recently asked first.

// RequestOrder says which of the announcers that were not asked yet a retry goes to.
type RequestOrder int

const (
	// RequestFailedLast draws one among those that have not failed, and among the others only if
	// there is none.
	RequestFailedLast RequestOrder = iota
	// RequestAtRandom draws one of them all.
	RequestAtRandom
	// RequestSoonest takes the one whose answer the router expects soonest, from its own requests
	// (requestsoonest.go).
	RequestSoonest
)

// AnswerSample is what a router learns from one request. Either the answer, a message of Topic of
// Size bytes, came Took after the request, or, with Missed set, the window Took ended without any
// answer of the peer, and Size is 0.
type AnswerSample struct {
	Topic  string
	Size   int
	Took   time.Duration
	Missed bool
}

// RequestTrace reports the requests of one router. Each function may be nil. They run on the
// router's event loop and must not block.
type RequestTrace struct {
	// Asked is called for each request with the peer it goes to. retry is set when the id was
	// requested before.
	Asked func(p peer.ID, topic string, retry bool)
	// Arrived is called for each message that was announced before it arrived, with the time in
	// between.
	Arrived func(topic string, after time.Duration)
	// Chosen is called for each choice among several peers, with all of them and the one asked.
	Chosen func(topic string, among []peer.ID, p peer.ID)
	// Learned is called with the first answer to the requests that went to a peer together (for
	// messages below and from 10,000 bytes apart), with an answer that ends a failure, and with each
	// window that makes a peer fail. The last sample of a peer tells whether it has failed. With
	// RequestSoonest it is called with each sample that moves an estimate.
	Learned func(p peer.ID, s AnswerSample)
}

// RequestOrderStat counts what WithRequestOrder did at one node.
type RequestOrderStat struct {
	// Retries counts the requests for an id that was requested before.
	Retries int64
	// Choices counts the decisions among several peers, and Known those in which some of the peers
	// had failed and others had not, or, with RequestSoonest, those that went to a peer that the
	// router had an answer or a missed window of.
	Choices, Known int64
}

// answerTimes holds when the newest requests were sent that gave a sample: by an answer below and
// from largeAnswer bytes, and by a missed window.
type answerTimes struct {
	heard [2]time.Time
	lost  time.Time
}

// largeAnswer is the size in bytes from which on an answer counts as large.
const largeAnswer = 10_000

type requestOrder struct {
	order     RequestOrder
	trace     RequestTrace
	soonest   *soonest             // RequestSoonest's estimates, nil in the other orders
	since     map[string]time.Time // when each missing id was first announced
	times     map[peer.ID]*answerTimes
	failed    map[peer.ID]bool
	lastHeard map[peer.ID]time.Time // each peer's last answer

	retries, choices, known atomic.Int64
}

// WithFailedPeersLast has a retry ask a random announcer among those that have not failed, and the
// failed ones only when nobody else is left. trace reports the requests. Requires WithRequestRules
// first, which measures the answers.
func WithFailedPeersLast(trace RequestTrace) Option {
	return WithRequestOrder(RequestFailedLast, trace)
}

// WithRequestOrder has a retry ask an announcer that order picks. trace reports the requests. Requires
// WithRequestRules first, which measures the answers.
func WithRequestOrder(order RequestOrder, trace RequestTrace) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("an order of requests requires a gossipsub router")
		}
		if gs.reqRules == nil {
			return fmt.Errorf("an order of requests requires WithRequestRules first")
		}
		if order < RequestFailedLast || order > RequestSoonest {
			return fmt.Errorf("unknown order of requests %d", order)
		}
		gs.reqOrder = &requestOrder{
			order:     order,
			trace:     trace,
			since:     make(map[string]time.Time),
			times:     make(map[peer.ID]*answerTimes),
			failed:    make(map[peer.ID]bool),
			lastHeard: make(map[peer.ID]time.Time),
		}
		if order == RequestSoonest {
			gs.reqOrder.soonest = newSoonest()
		}
		return nil
	}
}

// RequestOrderStats returns what WithRequestOrder did at this node. ok is false without it.
func (p *PubSub) RequestOrderStats() (s RequestOrderStat, ok bool) {
	gs, isGossip := p.rt.(*GossipSubRouter)
	if !isGossip || gs.reqOrder == nil {
		return s, false
	}
	o := gs.reqOrder
	return RequestOrderStat{Retries: o.retries.Load(), Choices: o.choices.Load(), Known: o.known.Load()}, true
}

// The functions below run on the router's event loop. Those of a nil requestOrder do nothing.

// announced notes when mid got its first announcer.
func (o *requestOrder) announced(mid string) {
	if o == nil {
		return
	}
	if _, known := o.since[mid]; !known {
		o.since[mid] = time.Now()
	}
}

// arrived reports how long after its first announcement mid arrived, a message of size bytes, if one
// came before it.
func (o *requestOrder) arrived(mid, topic string, size int) {
	if o == nil {
		return
	}
	if o.soonest != nil {
		o.soonest.sizes[topic] = size
	}
	if o.trace.Arrived == nil {
		return
	}
	if at, ok := o.since[mid]; ok {
		o.trace.Arrived(topic, time.Since(at))
	}
}

// forget drops what is kept about mid, which has arrived or has no announcer left.
func (o *requestOrder) forget(mid string) {
	if o != nil {
		delete(o.since, mid)
	}
}

// asked counts and reports a request to p for mid, a message of topic, with its window.
func (o *requestOrder) asked(mid string, p peer.ID, topic string, window time.Duration, retry bool) {
	if o == nil {
		return
	}
	if o.soonest != nil {
		o.soonest.asked(mid, p, topic, window)
	}
	if retry {
		o.retries.Add(1)
	}
	if o.trace.Asked != nil {
		o.trace.Asked(p, topic, retry)
	}
}

// answered learns from p's answer of size bytes, a message of topic, to a request for mid sent at at.
// Many ids go out in one RPC, and their answers queue behind each other, so only the first answer to
// the requests of one time is a sample. An answer that ends a failure is always one.
func (o *requestOrder) answered(mid string, p peer.ID, topic string, size int, at time.Time, took time.Duration) {
	if o == nil {
		return
	}
	if o.soonest != nil {
		if s := (AnswerSample{Topic: topic, Size: size, Took: took}); o.soonest.answered(mid, p, at, s) {
			o.learned(p, s)
		}
		return
	}
	class := 0
	if size >= largeAnswer {
		class = 1
	}
	if t := o.timesOf(p); at.After(t.heard[class]) || o.failed[p] {
		t.heard[class] = at
		delete(o.failed, p)
		o.learned(p, AnswerSample{Topic: topic, Size: size, Took: took})
	}
	o.lastHeard[p] = time.Now()
}

// missed runs when the window of a request sent to p at at has ended without its answer. p fails if
// it has answered nothing since then. The requests of one time count once.
func (o *requestOrder) missed(p peer.ID, topic string, at time.Time, window time.Duration) {
	if o == nil {
		return
	}
	if o.soonest != nil {
		if s := (AnswerSample{Topic: topic, Took: window, Missed: true}); o.soonest.missed(p, at, s) {
			o.learned(p, s)
		}
		return
	}
	if t := o.timesOf(p); !o.lastHeard[p].After(at) && at.After(t.lost) {
		t.lost = at
		o.failed[p] = true
		o.learned(p, AnswerSample{Topic: topic, Took: window, Missed: true})
	}
}

func (o *requestOrder) learned(p peer.ID, s AnswerSample) {
	if o.trace.Learned != nil {
		o.trace.Learned(p, s)
	}
}

func (o *requestOrder) timesOf(p peer.ID) *answerTimes {
	t := o.times[p]
	if t == nil {
		t = &answerTimes{}
		o.times[p] = t
	}
	return t
}

// gone drops what was learned about a peer that disconnected.
func (o *requestOrder) gone(p peer.ID) {
	if o != nil {
		delete(o.times, p)
		delete(o.failed, p)
		delete(o.lastHeard, p)
		if o.soonest != nil {
			delete(o.soonest.peers, p)
		}
	}
}

// chooseOffer picks whom to ask for mid among cands, the peers that offer it and were not asked yet,
// in the order of their peer ids. It may reorder cands.
func (gs *GossipSubRouter) chooseOffer(mid string, cands []peer.ID) peer.ID {
	o := gs.reqOrder
	if o == nil || len(cands) == 1 {
		return cands[0]
	}
	gs.shufflePeers(cands)
	o.choices.Add(1)
	p, known := cands[0], false
	switch o.order {
	case RequestAtRandom:
	case RequestSoonest:
		p, known = o.soonest.first(cands, gs.offerTopic[mid])
	default:
		hasFailed := func(p peer.ID) bool { return o.failed[p] }
		good := slices.IndexFunc(cands, func(p peer.ID) bool { return !hasFailed(p) })
		known = good >= 0 && slices.ContainsFunc(cands, hasFailed)
		p = cands[max(good, 0)]
	}
	if known {
		o.known.Add(1)
	}
	if o.trace.Chosen != nil {
		o.trace.Chosen(gs.offerTopic[mid], cands, p)
	}
	return p
}

// windowEnded is what the timer of mid's request to p runs, once the request's window has ended. It
// notes whether p failed, and requests mid again if it is still missing. Only these requests count as
// the timers' retries.
func (gs *GossipSubRouter) windowEnded(mid string, p peer.ID) {
	if r := gs.reqRules; r != nil {
		if req, open := r.sent[mid][p]; open && time.Since(req.at) >= req.window {
			gs.reqOrder.missed(p, req.topic, req.at, req.window)
		}
	}
	if gs.retryOfferedPull(mid) && gs.offerRetryCtr != nil {
		gs.offerRetryCtr.Add(1)
	}
}
