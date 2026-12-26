package pubsub

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// The request rules.
//
// The IWANT discipline, the offer table and the commitment park (iwantdiscipline.go) ask one
// announcer at a time with two fixed clocks. They forget what a parked peer announces, and they
// retry without looking at the peer again. Each field of RequestRules changes one of these:
//
//   - Quantile measures the clocks: the window before an id is asked for again is an estimate of
//     the asked peer's response time, and the peer's deadline is twice that window. Both are fixed
//     when the request is made. ByTopic measures over all peers, but for each topic apart, so that
//     the answers with small messages don't set the window of a large one.
//   - ParkedOffers keeps a parked peer's announcements, and asks the peer when no other peer offers
//     the id.
//   - RetryChecks looks at the peer before a retry: it has to be connected, at or above the gossip
//     threshold, and within the number of ids one peer may be asked for in a heartbeat. An id that
//     this last limit stops is asked for again when the heartbeat resets the limit.
//   - ReplaceFailed lets a new announcer of an id take the place of one that didn't deliver, when
//     the id has as many announcers as the table keeps.

// RequestRules are the rules that WithRequestRules turns on. The zero value turns on none.
type RequestRules struct {
	// Quantile is the share of a peer's response times that its window should cover, in (0, 1). 0
	// leaves the discipline's fixed window and the park's fixed deadline. Floor and Ceiling bound
	// the measured window.
	Quantile       float64
	Floor, Ceiling time.Duration
	// ByTopic keeps one estimate for each topic, over all peers, in place of one for each peer. It
	// starts at the discipline's fixed window.
	ByTopic       bool
	ParkedOffers  bool
	RetryChecks   bool
	ReplaceFailed bool
}

// requestMinSamples is how many responses a peer needs before its own estimate replaces the one
// over all peers.
const requestMinSamples = 8

// RequestWindowBounds are the upper ends of the bins of RequestRulesStat.Windows. The last bin has
// none.
var RequestWindowBounds = [...]time.Duration{200 * time.Millisecond, 250 * time.Millisecond,
	300 * time.Millisecond, 400 * time.Millisecond, 600 * time.Millisecond, 800 * time.Millisecond,
	1200 * time.Millisecond, 2 * time.Second, 3 * time.Second}

// AnswerTimeBounds are the upper ends of the bins of time of RequestRulesStat.Answers, and
// AnswerSizeBounds those of its classes of message size in bytes. The last bin and the last class
// have none.
var (
	AnswerTimeBounds = [...]time.Duration{50 * time.Millisecond, 100 * time.Millisecond,
		200 * time.Millisecond, 300 * time.Millisecond, 400 * time.Millisecond, 600 * time.Millisecond,
		800 * time.Millisecond, 1200 * time.Millisecond, 2 * time.Second, 3 * time.Second}
	AnswerSizeBounds = [...]int{10_000, 100_000, 500_000}
)

// responseQuantile tracks a quantile of response times. Each response moves the estimate by a
// fixed share of its value, so it follows a distribution that drifts.
type responseQuantile struct {
	est time.Duration
	n   int
}

func (r *responseQuantile) observe(sample time.Duration, q float64) {
	r.n++
	if r.est == 0 {
		r.est = sample
		return
	}
	step := max(float64(r.est)*0.10, float64(time.Millisecond))
	if sample <= r.est {
		r.est -= time.Duration(step * (1 - q))
	} else {
		r.est += time.Duration(step * q)
	}
}

// sentRequest is the first request for an id to one peer that has not answered it yet.
type sentRequest struct {
	at     time.Time
	window time.Duration
	topic  string
}

type requestRules struct {
	RequestRules
	all     responseQuantile
	peers   map[peer.ID]*responseQuantile
	byTopic map[string]*responseQuantile // with ByTopic, in place of all and peers
	// sent outlives the id's delivery, so that an answer that comes after another peer's counts too.
	sent map[string]map[peer.ID]sentRequest
	// waiting holds the ids whose request a limit stopped, until the next heartbeat.
	waiting map[string]struct{}

	windows                                [len(RequestWindowBounds) + 1]atomic.Int64
	answers                                [len(AnswerSizeBounds) + 1][len(AnswerTimeBounds) + 1]atomic.Int64
	own, responses, late                   atomic.Int64
	parkedKept, parkedAsked                atomic.Int64
	stopGone, stopScore, stopLimit, waited atomic.Int64
	replaced, goneOffers                   atomic.Int64

	// topics splits windows and own by the topic of the id asked for.
	topicMu sync.Mutex
	topics  map[string]*RequestWindowStat
}

// RequestWindowStat describes one topic's requests at one node: how many there were, how many of
// them were for an id that had been asked for before, how many used the asked peer's own estimate,
// and their windows in the bins of RequestRulesStat.Windows.
type RequestWindowStat struct {
	Requests, Again, Own int64
	Windows              [len(RequestWindowBounds) + 1]int64
}

// RequestRulesStat counts what the rules did at one node.
type RequestRulesStat struct {
	// Windows counts the requests by their window, up to each of RequestWindowBounds and above the
	// last. OwnEstimate is how many of them used the asked peer's own estimate.
	Windows     [len(RequestWindowBounds) + 1]int64
	OwnEstimate int64
	// Responses counts the answers measured, and Late those that came after their request's window.
	Responses, Late int64
	// Answers splits Responses by the message's size, up to each of AnswerSizeBounds and above the
	// last, and then by the time the answer took, up to each of AnswerTimeBounds and above the last.
	Answers [len(AnswerSizeBounds) + 1][len(AnswerTimeBounds) + 1]int64
	// ParkedOffers counts the announcements of missing ids that came from parked peers, ParkedAsked
	// the requests that went to a parked peer because no other peer offered the id.
	ParkedOffers, ParkedAsked int64
	// StoppedGone, StoppedScore and StoppedLimit count the (id, peer) pairs that a retry passed over
	// because of each check, and Waited the ids that waited for the heartbeat to reset the limit.
	StoppedGone, StoppedScore, StoppedLimit, Waited int64
	// Replaced counts the offers that made room for a new announcer, GoneOffers those dropped
	// because their peer disconnected.
	Replaced, GoneOffers int64
}

// WithRequestRules turns on the rules that are set in rules. It requires WithIWantDiscipline,
// WithOfferTable and WithIHaveCommitmentPark first.
func WithRequestRules(rules RequestRules) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("request rules require a gossipsub router")
		}
		if gs.iwantAsked == nil || gs.offerTable == nil || gs.iwantPromised == nil {
			return fmt.Errorf("request rules require WithIWantDiscipline, WithOfferTable and WithIHaveCommitmentPark first")
		}
		if rules.Quantile != 0 {
			if rules.Quantile <= 0 || rules.Quantile >= 1 {
				return fmt.Errorf("request rules: quantile %v is not in (0, 1)", rules.Quantile)
			}
			if rules.Floor <= 0 || rules.Floor > rules.Ceiling {
				return fmt.Errorf("request rules: the window needs 0 < floor <= ceiling, got %v and %v", rules.Floor, rules.Ceiling)
			}
			gs.iwantMeasured = make(map[string]time.Duration)
		} else if rules.ByTopic {
			return fmt.Errorf("request rules: a window for each topic needs a quantile")
		}
		gs.reqRules = &requestRules{
			RequestRules: rules,
			peers:        make(map[peer.ID]*responseQuantile),
			byTopic:      make(map[string]*responseQuantile),
			sent:         make(map[string]map[peer.ID]sentRequest),
			waiting:      make(map[string]struct{}),
			topics:       make(map[string]*RequestWindowStat),
		}
		return nil
	}
}

// RequestRulesStats returns what WithRequestRules did at this node. ok is false without it.
func (p *PubSub) RequestRulesStats() (s RequestRulesStat, ok bool) {
	gs, isGossip := p.rt.(*GossipSubRouter)
	if !isGossip || gs.reqRules == nil {
		return s, false
	}
	r := gs.reqRules
	for i := range r.windows {
		s.Windows[i] = r.windows[i].Load()
	}
	for c := range r.answers {
		for i := range r.answers[c] {
			s.Answers[c][i] = r.answers[c][i].Load()
		}
	}
	s.OwnEstimate, s.Responses, s.Late = r.own.Load(), r.responses.Load(), r.late.Load()
	s.ParkedOffers, s.ParkedAsked = r.parkedKept.Load(), r.parkedAsked.Load()
	s.StoppedGone, s.StoppedScore, s.StoppedLimit, s.Waited = r.stopGone.Load(), r.stopScore.Load(), r.stopLimit.Load(), r.waited.Load()
	s.Replaced, s.GoneOffers = r.replaced.Load(), r.goneOffers.Load()
	return s, true
}

// RequestWindowsByTopic splits RequestRulesStat's Windows and OwnEstimate by topic. It returns nil
// without WithRequestRules.
func (p *PubSub) RequestWindowsByTopic() map[string]RequestWindowStat {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok || gs.reqRules == nil {
		return nil
	}
	r := gs.reqRules
	r.topicMu.Lock()
	defer r.topicMu.Unlock()
	out := make(map[string]RequestWindowStat, len(r.topics))
	for topic, s := range r.topics {
		out[topic] = *s
	}
	return out
}

func (r *requestRules) countWindow(topic string, bin int, own, again bool) {
	r.topicMu.Lock()
	defer r.topicMu.Unlock()
	s := r.topics[topic]
	if s == nil {
		s = &RequestWindowStat{}
		r.topics[topic] = s
	}
	s.Requests++
	s.Windows[bin]++
	if own {
		s.Own++
	}
	if again {
		s.Again++
	}
}

// The functions below run on the router's event loop.

// windowFor returns how long to wait for p's answer: p's own estimate once p has sent enough
// answers, else the estimate over all peers, else the discipline's fixed window, all within the
// floor and the ceiling. With ByTopic it is the topic's estimate, else the fixed window.
func (gs *GossipSubRouter) windowFor(p peer.ID, topic string) (w time.Duration, own bool) {
	r := gs.reqRules
	w = gs.iwantWindow
	if r.ByTopic {
		if q := r.byTopic[topic]; q != nil {
			w = q.est
		}
		return min(max(w, r.Floor), r.Ceiling), false
	}
	if r.all.n > 0 {
		w = r.all.est
	}
	if q := r.peers[p]; q != nil && q.n >= requestMinSamples {
		w, own = q.est, true
	}
	return min(max(w, r.Floor), r.Ceiling), own
}

// noteRequest records a request for mid to p as iwantAllowed grants it, and sets the id's window.
// iwantAllowed calls it before it records p among the peers asked for mid.
func (gs *GossipSubRouter) noteRequest(mid string, p peer.ID) {
	r := gs.reqRules
	if r == nil {
		return
	}
	own := false
	if r.Quantile > 0 {
		gs.iwantMeasured[mid], own = gs.windowFor(p, gs.offerTopic[mid])
		if own {
			r.own.Add(1)
		}
	}
	w, topic, again := gs.iwantWindowOf(mid), gs.offerTopic[mid], len(gs.offerTried[mid]) > 0
	gs.reqOrder.asked(mid, p, topic, w, again)
	bin, _ := slices.BinarySearch(RequestWindowBounds[:], w)
	r.windows[bin].Add(1)
	r.countWindow(topic, bin, own, again)
	if r.sent[mid] == nil {
		r.sent[mid] = make(map[peer.ID]sentRequest)
	}
	if _, open := r.sent[mid][p]; !open {
		r.sent[mid][p] = sentRequest{at: time.Now(), window: w, topic: topic}
	}
}

// promiseWait returns how long the peer just asked for mid has before it counts as failed.
func (gs *GossipSubRouter) promiseWait(mid string) time.Duration {
	if gs.reqRules != nil && gs.reqRules.Quantile > 0 {
		return 2 * gs.iwantWindowOf(mid)
	}
	return gs.parkPromise
}

// noteResponse measures p's answer to a request for mid, a message of size bytes. A copy that comes
// after the first arrival counts too: leaving it out would keep the slow answers out of the
// estimate. Preprocess calls it for the first copy, and shouldPush for a later one.
func (gs *GossipSubRouter) noteResponse(mid string, p peer.ID, size int) {
	r := gs.reqRules
	if r == nil {
		return
	}
	req, ok := r.sent[mid][p]
	if !ok {
		return
	}
	delete(r.sent[mid], p)
	if len(r.sent[mid]) == 0 {
		delete(r.sent, mid)
	}
	took := time.Since(req.at)
	gs.reqOrder.answered(mid, p, req.topic, size, req.at, took)
	r.responses.Add(1)
	class, _ := slices.BinarySearch(AnswerSizeBounds[:], size)
	bin, _ := slices.BinarySearch(AnswerTimeBounds[:], took)
	r.answers[class][bin].Add(1)
	if took > req.window {
		r.late.Add(1)
	}
	if r.Quantile == 0 {
		return
	}
	if r.ByTopic {
		q := r.byTopic[req.topic]
		if q == nil {
			q = &responseQuantile{est: gs.iwantWindow}
			r.byTopic[req.topic] = q
		}
		q.observe(took, r.Quantile)
		return
	}
	if r.peers[p] == nil {
		r.peers[p] = &responseQuantile{}
	}
	r.peers[p].observe(took, r.Quantile)
	r.all.observe(took, r.Quantile)
}

// keepsParkedOffers reports whether a parked peer's announcements are stored and used last.
func (gs *GossipSubRouter) keepsParkedOffers() bool {
	return gs.reqRules != nil && gs.reqRules.ParkedOffers
}

// mayRetry looks at p again before a retry. limited is set when only the number of ids asked of p
// in this heartbeat stands in the way.
func (gs *GossipSubRouter) mayRetry(p peer.ID) (ok, limited bool) {
	r := gs.reqRules
	if r == nil || !r.RetryChecks {
		return true, false
	}
	if _, connected := gs.peers[p]; !connected {
		r.stopGone.Add(1)
		return false, false
	}
	if gs.score.Score(p) < gs.gossipThreshold {
		r.stopScore.Add(1)
		return false, false
	}
	if gs.iasked[p] >= gs.params.MaxIHaveLength {
		r.stopLimit.Add(1)
		return false, true
	}
	return true, false
}

// waitForLimit keeps mids for the next heartbeat, which resets the limit that stopped their
// requests.
func (gs *GossipSubRouter) waitForLimit(mids ...string) {
	r := gs.reqRules
	if r == nil || !r.RetryChecks {
		return
	}
	for _, mid := range mids {
		if _, known := r.waiting[mid]; !known {
			r.waiting[mid] = struct{}{}
			r.waited.Add(1)
		}
	}
}

// sweepRequests asks again for the ids that waited for the limit, and forgets the requests that
// are as old as an offer may get. The heartbeat calls it once it has reset the limits.
func (gs *GossipSubRouter) sweepRequests() {
	r := gs.reqRules
	if r == nil {
		return
	}
	for mid, peers := range r.sent {
		for p, req := range peers {
			if time.Since(req.at) >= offerTTL {
				delete(peers, p)
			}
		}
		if len(peers) == 0 {
			delete(r.sent, mid)
		}
	}
	if len(r.waiting) == 0 {
		return
	}
	mids := make([]string, 0, len(r.waiting))
	for mid := range r.waiting {
		mids = append(mids, mid)
	}
	clear(r.waiting)
	slices.Sort(mids)
	for _, mid := range mids {
		gs.retryOfferedPull(mid)
	}
}

// replaceFailed makes room for p, a new announcer of mid, when the id has as many announcers as the
// table keeps. It drops the offer of the peer whose request for mid is the longest past its
// deadline, or else the offer of a parked peer. A parked p replaces nobody. It reports whether it
// made room.
func (gs *GossipSubRouter) replaceFailed(mid string, p peer.ID) bool {
	r := gs.reqRules
	if r == nil || !r.ReplaceFailed || gs.peerParked(p) {
		return false
	}
	var out peer.ID
	var over time.Duration
	parked := false
	for q := range gs.offerTable[mid] {
		if req, ok := r.sent[mid][q]; ok {
			wait := gs.parkPromise
			if r.Quantile > 0 {
				wait = 2 * req.window
			}
			if past := time.Since(req.at) - wait; past >= 0 && (out == "" || parked || past > over || past == over && q < out) {
				out, over, parked = q, past, false
				continue
			}
		}
		if (out == "" || parked && q < out) && gs.peerParked(q) {
			out, parked = q, true
		}
	}
	if out == "" {
		return false
	}
	delete(gs.offerTable[mid], out)
	gs.offerCount(out, -1)
	r.replaced.Add(1)
	return true
}

// requestPeerGone drops what the rules hold for a peer that disconnected. forgetOffers drops its offers.
func (gs *GossipSubRouter) requestPeerGone(p peer.ID) {
	r := gs.reqRules
	if r == nil {
		return
	}
	delete(r.peers, p)
	gs.reqOrder.gone(p)
	for mid, peers := range r.sent {
		delete(peers, p)
		if len(peers) == 0 {
			delete(r.sent, mid)
		}
	}
}
