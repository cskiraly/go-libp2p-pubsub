package pubsub

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// newOrderNode is a rule node that asks failed peers last. Its window is 200 ms.
func newOrderNode(t *testing.T, trace RequestTrace, peers ...peer.ID) *ruleNode {
	t.Helper()
	n := newRuleNode(t, &RequestRules{ParkedOffers: true, RetryChecks: true}, peers...)
	n.do(func() {
		if err := WithFailedPeersLast(trace)(n.ps); err != nil {
			t.Error(err)
		}
	})
	return n
}

func (n *ruleNode) order() RequestOrderStat {
	s, ok := n.ps.RequestOrderStats()
	if !ok {
		n.t.Fatal("no request order")
	}
	return s
}

// askedOf returns the peers that ids were requested from since the last call, as "peer:id", in the
// order of peers.
func (n *ruleNode) askedOf(peers ...peer.ID) (out []string) {
	for _, p := range peers {
		for _, mid := range n.retried(p) {
			out = append(out, fmt.Sprintf("%s:%s", string(p), mid))
		}
	}
	return out
}

func TestRequestOrderFailedLast(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newOrderNode(t, RequestTrace{}, "a", "b", "c", "d")
		// round has c announce mid first and leave it unanswered, a and b announce it too, and answers it from whom
		// the retry went to; it returns that peer
		round := func(mid string) (to string) {
			n.want("the first announcer, at once", n.offer("c", mid), mid)
			n.offer("a", mid)
			n.offer("b", mid)
			time.Sleep(206 * time.Millisecond)
			for _, p := range []peer.ID{"a", "b", "c"} {
				if len(n.retried(p)) > 0 {
					to += string(p)
				}
			}
			n.do(func() { n.gs.clearIHaveCounters() })
			return to
		}
		// a lets a window end, and b delivers that message before a is parked
		n.offer("a", "first")
		n.offer("b", "first")
		time.Sleep(206 * time.Millisecond)
		if got := n.askedOf("a", "b"); !slices.Equal(got, []string{"b:first"}) && !slices.Equal(got, []string{"a:first", "b:first"}) {
			t.Fatalf("asked %q, want b after a", got)
		}
		n.deliver("b", "first")
		time.Sleep(210 * time.Millisecond)
		n.do(func() {
			if n.gs.peerParked("a") {
				t.Error("a is parked although the message arrived in time")
			}
		})
		for i := range 20 {
			mid := fmt.Sprintf("m%d", i)
			if to := round(mid); to != "b" {
				t.Fatalf("retry %d went to %q, want b while a has failed", i, to)
			}
			n.deliver("b", mid)
			n.do(func() { clear(n.gs.parkedUntil) })
		}
		n.deliver("a", "first") // late, and a duplicate
		seen := map[string]int{}
		for i := range 60 {
			mid := fmt.Sprintf("n%d", i)
			to := round(mid)
			seen[to]++
			n.deliver(peer.ID(to), mid)
			n.do(func() { clear(n.gs.parkedUntil) })
		}
		if seen["a"] < 12 || seen["b"] < 12 || seen["a"]+seen["b"] != 60 {
			t.Errorf("after a's late answer the retries went to %v, want about half to each of a and b", seen)
		}
		n.want("a failed peer is asked", n.offer("c", "last"), "last") // at once, as the first announcer
		time.Sleep(206 * time.Millisecond)
		if s := n.order(); s.Choices != 80 || s.Known != 20 {
			t.Errorf("%d choices, %d of them with a failed peer beside a good one; want 80 and 20", s.Choices, s.Known)
		}
	})
}

func TestRequestOrderFailedNot(t *testing.T) {
	failed := func(n *ruleNode, p peer.ID) (is bool) {
		n.do(func() { is = n.gs.reqOrder.failed[p] })
		return is
	}
	t.Run("a slow answer brings the peer back", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newOrderNode(t, RequestTrace{}, "a", "b", "c")
			n.want("the first announcer, at once", n.offer("a", "m"), "m")
			time.Sleep(206 * time.Millisecond) // nobody else offers m
			if !failed(n, "a") {
				t.Error("a hasn't failed after a window without an answer")
			}
			n.deliver("a", "m") // the first copy, after the window
			if failed(n, "a") {
				t.Error("a is still last after its answer")
			}
		})
	})
	t.Run("a peer that works through several requests doesn't fail", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newOrderNode(t, RequestTrace{}, "a", "b", "c")
			for _, mid := range []string{"m1", "m2", "m3"} {
				n.want("the first announcer, at once", n.offer("a", mid), mid)
			}
			time.Sleep(150 * time.Millisecond)
			n.deliver("a", "m1")
			time.Sleep(56 * time.Millisecond) // the windows of m2 and m3 have ended
			if failed(n, "a") {
				t.Error("a has failed although it answered within the window")
			}
			n.deliver("b", "m2")
			n.deliver("b", "m3")
			n.offer("a", "m4")
			time.Sleep(206 * time.Millisecond) // and it leaves the next one
			if !failed(n, "a") {
				t.Error("a hasn't failed although it answered nothing for a window")
			}
			n.do(func() { n.gs.reqOrder.gone("a") })
			if failed(n, "a") {
				t.Error("a's failure outlives its connection")
			}
		})
	})
}

func TestRequestOrderSamples(t *testing.T) {
	t.Run("the last sample tells whether the peer has failed", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			var last map[peer.ID]AnswerSample
			var learned []string
			n := newOrderNode(t, RequestTrace{Learned: func(p peer.ID, s AnswerSample) {
				last[p] = s
				learned = append(learned, fmt.Sprintf("%s %v %t", string(p), s.Took, s.Missed))
			}}, "a", "b")
			last = make(map[peer.ID]AnswerSample)
			check := func(when string, failed bool) {
				t.Helper()
				n.do(func() {
					if got := n.gs.reqOrder.failed["a"]; got != failed || last["a"].Missed != failed {
						t.Errorf("%s: failed %t, the last sample %+v; want %t", when, got, last["a"], failed)
					}
				})
			}
			n.offer("a", "m1", "m2", "m3") // one frame
			time.Sleep(100 * time.Millisecond)
			n.deliver("a", "m1")
			n.deliver("a", "m2") // no sample: the frame has one
			check("after an answer", false)
			time.Sleep(110 * time.Millisecond)
			check("after the window of m3, which a has worked in", false)
			n.offer("a", "m4")
			time.Sleep(206 * time.Millisecond)
			check("after a window without an answer", true)
			n.deliver("a", "m3") // of the first frame, and still the answer that brings a back
			check("after a late answer", false)
			n.do(func() {
				if len(learned) != 3 || learned[0] != "a 100ms false" || learned[1] != "a 200ms true" || !strings.HasSuffix(learned[2], "false") {
					t.Errorf("samples %q, want an answer after 100 ms, a missed window of 200 ms and an answer", learned)
				}
			})
		})
	})
}

// TestRequestOrderDraws checks that a retry goes to each of the announcers not asked yet with the same
// probability, and that Chosen and Asked report it.
func TestRequestOrderDraws(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		peers := []peer.ID{"a", "b", "c", "d"}
		first, chosen, retries := map[peer.ID]int{}, map[peer.ID]int{}, 0
		n := newOrderNode(t, RequestTrace{
			Chosen: func(topic string, among []peer.ID, p peer.ID) {
				if topic != ruleTopic || len(among) != 3 || slices.Contains(among, "c") {
					t.Errorf("a choice in %q among %v", topic, among)
				}
				chosen[p]++
			},
			Asked: func(_ peer.ID, _ string, retry bool) {
				if retry {
					retries++
				}
			},
		}, peers...)
		for i := range 300 {
			mid := fmt.Sprintf("m%d", i)
			n.want("the first announcer, at once", n.offer("c", mid), mid)
			for _, p := range []peer.ID{"d", "b", "a"} {
				n.offer(p, mid)
			}
			time.Sleep(206 * time.Millisecond)
			for _, p := range peers {
				if len(n.retried(p)) > 0 {
					first[p]++
					n.deliver(p, mid)
				}
			}
			n.do(func() { n.gs.clearIHaveCounters(); clear(n.gs.parkedUntil) })
		}
		for _, p := range []peer.ID{"a", "b", "d"} {
			if first[p] < 65 || first[p] > 135 || chosen[p] != first[p] {
				t.Errorf("the retries of 300 ids went to %v (reported as %v), want about 100 for each of a, b and d", first, chosen)
				break
			}
		}
		if s := n.order(); s.Retries != 300 || retries != 300 || s.Choices != 300 {
			t.Errorf("counted %+v and %d retries reported, want 300 retries and choices", s, retries)
		}
	})
}

// TestRequestOrderArrived checks the time reported from an id's first announcement to its arrival.
func TestRequestOrderArrived(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		var took []time.Duration
		n := newOrderNode(t, RequestTrace{Arrived: func(topic string, after time.Duration) {
			if topic != ruleTopic {
				t.Errorf("topic %q", topic)
			}
			took = append(took, after)
		}}, "a", "b")
		n.offer("a", "requested", "pushed")
		time.Sleep(20 * time.Millisecond)
		n.offer("b", "requested")
		n.deliver("b", "pushed")
		n.deliver("b", "never announced")
		time.Sleep(60 * time.Millisecond)
		n.deliver("a", "requested")
		n.deliver("b", "requested") // a second copy
		if want := []time.Duration{20 * time.Millisecond, 80 * time.Millisecond}; !slices.Equal(took, want) {
			t.Errorf("reported %v, want %v", took, want)
		}
		n.do(func() {
			if len(n.gs.reqOrder.since) != 0 {
				t.Errorf("state left after the arrivals: %v", n.gs.reqOrder.since)
			}
		})
	})
}

func TestRequestOrderOption(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, nil)
		if err := WithFailedPeersLast(RequestTrace{})(n.ps); err == nil {
			t.Error("accepted without WithRequestRules")
		}
		if _, ok := n.ps.RequestOrderStats(); ok {
			t.Error("counters without the option")
		}
	})
}
