package pubsub

import (
	"cmp"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// RequestSoonest: whose answer the router expects first.
//
// The router measures its own requests. Of each peer it keeps a smoothed delay, the time its answers
// with small messages took, and a smoothed time per byte, from what its answers with large messages
// took beyond that delay. It expects an answer after the delay, plus the time per byte for the bytes
// it has asked of the peer and not received yet and for those of the message itself. A topic's newest
// message gives the size.
//
// The requests that go to a peer at one time give one sample, since their answers queue behind each
// other: the first answer, for small and for large messages apart. If none of them is answered within
// the window, they count as an answer after twice the window, so a peer that fails now and then sinks
// by how often it fails. A late answer counts as well.
//
// What the router hasn't measured of a peer it takes as the mean over all answers. So an unknown peer
// comes after one known as fast and before one known as slow. Peers with equal estimates are drawn at
// random. The first request for an id goes to its first announcer in any case, and so keeps bringing
// samples of peers that the estimates would not choose.

// smoothed is an estimate that moves a quarter of the way to each sample, from a start.
type smoothed struct {
	value float64
	known bool
}

func (e *smoothed) add(sample, start float64) {
	if !e.known {
		e.value, e.known = start, true
	}
	e.value += (sample - e.value) / 4
}

func (e *smoothed) or(other float64) float64 {
	if e.known {
		return e.value
	}
	return other
}

// sampleMean is the mean of the samples of all peers.
type sampleMean struct{ sum, n float64 }

func (m *sampleMean) add(sample float64) { m.sum, m.n = m.sum+sample, m.n+1 }
func (m *sampleMean) mean() float64      { return m.sum / max(m.n, 1) }

// askedBytes is a request that is not answered yet. It counts until its window ends.
type askedBytes struct {
	size  int
	until time.Time
}

// peerAnswers is what the router measured of one peer, in seconds.
type peerAnswers struct {
	delay, perByte smoothed
	open           map[string]askedBytes // by message id
	heard          [2]time.Time          // when the newest requests were sent that gave a sample, small and large
	settled        map[time.Time]bool    // the times whose requests got an answer, or counted as missed
}

type soonest struct {
	peers          map[peer.ID]*peerAnswers
	sizes          map[string]int // the size of each topic's newest message
	delay, perByte sampleMean     // over the answers of all peers
}

func newSoonest() *soonest {
	return &soonest{peers: make(map[peer.ID]*peerAnswers), sizes: make(map[string]int)}
}

func (s *soonest) of(p peer.ID) *peerAnswers {
	a := s.peers[p]
	if a == nil {
		a = &peerAnswers{open: make(map[string]askedBytes), settled: make(map[time.Time]bool)}
		s.peers[p] = a
	}
	return a
}

func (s *soonest) asked(mid string, p peer.ID, topic string, window time.Duration) {
	s.of(p).open[mid] = askedBytes{size: s.sizes[topic], until: time.Now().Add(window)}
}

// answered learns from x, p's answer to the request for mid sent at at, and reports whether it did.
func (s *soonest) answered(mid string, p peer.ID, at time.Time, x AnswerSample) bool {
	a := s.of(p)
	delete(a.open, mid)
	a.settle(at)
	class := 0
	if x.Size >= largeAnswer {
		class = 1
	}
	if !at.After(a.heard[class]) {
		return false
	}
	a.heard[class] = at
	took := x.Took.Seconds()
	if class == 0 {
		s.delay.add(took)
		a.delay.add(took, s.delay.mean())
		return true
	}
	perByte := max(0, took-a.delay.or(s.delay.mean())) / float64(x.Size)
	s.perByte.add(perByte)
	a.perByte.add(perByte, s.perByte.mean())
	return true
}

// missed learns from x, a window that ended without p's answer to a request sent at at, and reports
// whether it did. The means over all peers leave it out.
func (s *soonest) missed(p peer.ID, at time.Time, x AnswerSample) bool {
	a := s.of(p)
	if a.settled[at] {
		return false
	}
	a.settle(at)
	took := 2 * x.Took.Seconds()
	if size := s.sizes[x.Topic]; size >= largeAnswer {
		a.perByte.add(max(0, took-a.delay.or(s.delay.mean()))/float64(size), s.perByte.mean())
	} else {
		a.delay.add(took, s.delay.mean())
	}
	return true
}

// settle notes that the requests of time at have had their say. The times older than an offer may get
// are dropped now and then.
func (a *peerAnswers) settle(at time.Time) {
	a.settled[at] = true
	if len(a.settled) > 256 {
		for t := range a.settled {
			if time.Since(t) >= offerTTL {
				delete(a.settled, t)
			}
		}
	}
}

// expects is how long after a request for a message of topic p's answer would come, in seconds.
func (s *soonest) expects(p peer.ID, topic string) float64 {
	bytes := s.sizes[topic]
	a := s.peers[p]
	if a == nil {
		return s.delay.mean() + float64(bytes)*s.perByte.mean()
	}
	now := time.Now()
	for mid, r := range a.open {
		if now.Before(r.until) {
			bytes += r.size
		} else {
			delete(a.open, mid)
		}
	}
	return a.delay.or(s.delay.mean()) + float64(bytes)*a.perByte.or(s.perByte.mean())
}

// first returns the one of cands whose answer is expected soonest, the first of them if several are,
// and whether the router has measured anything of it.
func (s *soonest) first(cands []peer.ID, topic string) (p peer.ID, known bool) {
	after := make(map[peer.ID]float64, len(cands))
	for _, c := range cands {
		after[c] = s.expects(c, topic)
	}
	p = slices.MinFunc(cands, func(x, y peer.ID) int { return cmp.Compare(after[x], after[y]) })
	a := s.peers[p]
	return p, a != nil && (a.delay.known || a.perByte.known)
}
