package pubsub

import (
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// newSoonestNode is a rule node with the order RequestSoonest. Its window is 200 ms.
func newSoonestNode(t *testing.T, order RequestOrder, trace RequestTrace, peers ...peer.ID) *ruleNode {
	t.Helper()
	n := newRuleNode(t, &RequestRules{ParkedOffers: true, RetryChecks: true}, peers...)
	n.do(func() {
		if err := WithRequestOrder(order, trace)(n.ps); err != nil {
			t.Error(err)
		}
	})
	return n
}

// TestSoonestEstimates follows one peer's estimates through answers and missed windows.
func TestSoonestEstimates(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		s := newSoonest()
		start := time.Now()
		at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
		near := func(what string, got, want float64) {
			t.Helper()
			if math.Abs(got-want) > 1e-9 {
				t.Errorf("%s: %v, want %v", what, got, want)
			}
		}
		small := func(p peer.ID, sent int, took time.Duration) bool {
			return s.answered("m", p, at(sent), AnswerSample{Topic: "small", Size: 1000, Took: took})
		}
		s.sizes["small"], s.sizes["large"] = 1000, 1_000_000
		if !small("a", 1, 100*time.Millisecond) {
			t.Error("the first answer is no sample")
		}
		near("a's delay after one answer", s.expects("a", "small"), 0.1)
		near("an unknown peer's, the mean", s.expects("b", "small"), 0.1)
		small("b", 1, 300*time.Millisecond) // the mean is 0.2 now, and b moves a quarter of the way from there
		near("b's delay", s.expects("b", "small"), 0.2+0.1/4)
		if small("a", 1, 500*time.Millisecond) {
			t.Error("a second answer to the requests of one time is a sample")
		}
		// 1 MB in 1.1 s, of which 0.1 s is the delay: 1 µs a byte
		s.answered("m", "a", at(2), AnswerSample{Topic: "large", Size: 1_000_000, Took: 1100 * time.Millisecond})
		near("a's large message", s.expects("a", "large"), 0.1+1)
		near("a's small message", s.expects("a", "small"), 0.1+0.001)
		// a missed window of 200 ms counts as an answer after 400 ms, once for the requests of one time
		miss := AnswerSample{Topic: "small", Took: 200 * time.Millisecond, Missed: true}
		if !s.missed("a", at(3), miss) || s.missed("a", at(3), miss) {
			t.Error("the requests of one time should count as missed once")
		}
		near("a's delay after a missed window", s.expects("a", "small"), 0.1+0.3/4+0.001)
		if s.missed("a", at(2), miss) {
			t.Error("requests that were answered count as missed")
		}
		near("the mean doesn't take it", s.delay.mean(), 0.2)
		// what is open counts until its window ends
		s.asked("x", "a", "large", 300*time.Millisecond)
		near("with 1 MB open", s.expects("a", "large"), 0.175+2)
		time.Sleep(300 * time.Millisecond)
		near("after its window", s.expects("a", "large"), 0.175+1)
	})
}

// TestSoonestChooses has c announce each message first and never answer. The retry goes to a or b.
func TestSoonestChooses(t *testing.T) {
	// retries runs rounds messages of size bytes; answer says after how long p answers the round's request, 0 for
	// never. It returns how often a and b were asked in the last half.
	retries := func(t *testing.T, order RequestOrder, rounds int, answer func(p peer.ID, round int) time.Duration) map[peer.ID]int {
		n := newSoonestNode(t, order, RequestTrace{}, "a", "b", "c")
		seen := map[peer.ID]int{}
		// First a and b announce some messages alone, which is how a router gets to know its peers.
		for i := range 16 {
			p, mid := []peer.ID{"a", "b"}[i%2], fmt.Sprintf("alone-%d", i)
			n.want("the first announcer, at once", n.offer(p, mid), mid)
			after := answer(p, i/2)
			if after == 0 {
				after = 500 * time.Millisecond // late, after the window
			}
			time.Sleep(after)
			n.deliver(p, mid)
			n.do(func() { n.gs.clearIHaveCounters(); clear(n.gs.parkedUntil) })
		}
		for i := range rounds {
			mid := fmt.Sprintf("m%d", i)
			n.want("the first announcer, at once", n.offer("c", mid), mid)
			n.offer("a", mid)
			n.offer("b", mid)
			time.Sleep(206 * time.Millisecond)
			for _, p := range []peer.ID{"a", "b"} {
				if len(n.retried(p)) == 0 {
					continue
				}
				if i >= rounds/2 {
					seen[p]++
				}
				if after := answer(p, i); after > 0 {
					time.Sleep(after)
					n.deliver(p, mid)
				}
			}
			time.Sleep(410 * time.Millisecond) // any window left ends
			n.retried("a")
			n.retried("b")
			n.deliver("c", mid)
			n.do(func() { n.gs.clearIHaveCounters(); clear(n.gs.parkedUntil) })
		}
		return seen
	}
	fast := func(p peer.ID, _ int) time.Duration {
		if p == "a" {
			return 20 * time.Millisecond
		}
		return 120 * time.Millisecond
	}
	// a is fast, but leaves every second request unanswered
	fails := func(p peer.ID, round int) time.Duration {
		if p == "a" && round%2 == 0 {
			return 0
		}
		return fast(p, round)
	}
	for _, c := range []struct {
		name   string
		order  RequestOrder
		answer func(peer.ID, int) time.Duration
		a      [2]int // how often a may be asked in 40 rounds
	}{
		{"the faster one", RequestSoonest, fast, [2]int{40, 40}},
		{"not the one that fails now and then", RequestSoonest, fails, [2]int{0, 2}},
		{"at random, whoever is faster", RequestAtRandom, fast, [2]int{9, 31}},
		{"at random, whoever fails", RequestAtRandom, fails, [2]int{9, 31}},
		// a comes back with its next answer, which only a first request can bring; here it gets none
		{"the failed one last", RequestFailedLast, fails, [2]int{0, 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				seen := retries(t, c.order, 80, c.answer)
				if seen["a"]+seen["b"] != 40 || seen["a"] < c.a[0] || seen["a"] > c.a[1] {
					t.Errorf("the retries went to %v, want a %d to %d times of 40", seen, c.a[0], c.a[1])
				}
			})
		})
	}
}

func TestRequestOrderUnknown(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, &RequestRules{})
		if err := WithRequestOrder(RequestSoonest+1, RequestTrace{})(n.ps); err == nil {
			t.Error("an unknown order was accepted")
		}
	})
}

// TestIWantWithholdingShare: the share holds over peers, ids and repeated requests, a request's draw is
// the same every time, and another seed draws others.
func TestIWantWithholdingShare(t *testing.T) {
	for _, share := range []float64{0.1, 0.5} {
		var asked, withheld atomic.Int64
		s := &withheldShare{share: share, seed: 7, asked: &asked, withheld: &withheld}
		other := &withheldShare{share: share, seed: 8}
		const n = 20_000
		both, changed := 0, 0
		for i := range n {
			p, mid := peer.ID(fmt.Sprintf("peer-%d", i%100)), fmt.Sprintf("message-%d", i/100)
			a, b := s.withholds(p, mid, 1), s.withholds(p, mid, 2)
			if a && b {
				both++
			}
			if a != other.withholds(p, mid, 1) {
				changed++
			}
			if again := (&withheldShare{share: share, seed: 7}).withholds(p, mid, 1); again != a {
				t.Fatal("two draws of one request differ")
			}
		}
		if got := float64(withheld.Load()) / float64(asked.Load()); asked.Load() != 2*n || math.Abs(got-share) > 0.01 {
			t.Errorf("share %v: %v of %d withheld", share, got, asked.Load())
		}
		if got := float64(both) / n; math.Abs(got-share*share) > 0.01 {
			t.Errorf("share %v: a request and its repeat are both withheld in %v, want %v", share, got, share*share)
		}
		if got := float64(changed) / n; math.Abs(got-2*share*(1-share)) > 0.015 {
			t.Errorf("share %v: another seed changes %v of the draws, want %v", share, got, 2*share*(1-share))
		}
	}
	if (*withheldShare)(nil).withholds("a", "m", 1) {
		t.Error("withheld without the option")
	}
	for _, share := range []float64{0, 1, -1} {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, nil)
			if err := WithIWantWithholdingShare(share, 1, nil, nil)(n.ps); err == nil {
				t.Errorf("the share %v was accepted", share)
			}
		})
	}
}

// TestWindowByTopic: each topic's window follows its own answers, whoever sent them, from the
// discipline's window on.
func TestWindowByTopic(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, &RequestRules{Quantile: 0.8, Floor: 50 * time.Millisecond, Ceiling: 3 * time.Second, ByTopic: true}, "a", "b")
		window := func(p peer.ID, topic string) (w time.Duration) {
			n.do(func() {
				var own bool
				if w, own = n.gs.windowFor(p, topic); own {
					t.Error("a peer's own estimate")
				}
			})
			return w
		}
		if w := window("a", ruleTopic); w != 200*time.Millisecond {
			t.Errorf("without an answer the window is %v, want the discipline's 200 ms", w)
		}
		for i := range 60 {
			mid := fmt.Sprintf("m%d", i)
			n.offer("a", mid)
			time.Sleep(20 * time.Millisecond)
			n.deliver("a", mid)
			n.do(func() { n.gs.clearIHaveCounters() })
		}
		if a, b := window("a", ruleTopic), window("b", ruleTopic); a != b || a > 100*time.Millisecond || a < 50*time.Millisecond {
			t.Errorf("after 60 answers in 20 ms the windows are %v and %v, want one of 50 to 100 ms for both peers", a, b)
		}
		if w := window("a", "another topic"); w != 200*time.Millisecond {
			t.Errorf("another topic's window is %v, want 200 ms", w)
		}
	})
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, nil)
		if err := WithRequestRules(RequestRules{ByTopic: true})(n.ps); err == nil || !strings.Contains(err.Error(), "quantile") {
			t.Errorf("accepted without a quantile: %v", err)
		}
	})
}
