package pubsub

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
)

// ruleNode is one router under the request rules, with peers that exist only in its tables, so that a
// test decides what each of them announces, answers and is asked.
type ruleNode struct {
	t  *testing.T
	ps *PubSub
	gs *GossipSubRouter
}

const ruleTopic = "t"

func newRuleNode(t *testing.T, rules *RequestRules, peers ...peer.ID) *ruleNode {
	t.Helper()
	params := DefaultGossipSubParams()
	params.HeartbeatInitialDelay = time.Hour // the tests reset the heartbeat's limits themselves
	opts := []Option{
		WithGossipSubParams(params),
		WithMessageSignaturePolicy(StrictNoSign), // deliver's messages carry neither
		WithMessageIdFn(func(m *pb.Message) string { return string(m.Data) }),
		WithIWantDiscipline(200 * time.Millisecond),
		WithOfferTable(nil),
		WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, nil, nil),
	}
	if rules != nil {
		opts = append(opts, WithRequestRules(*rules))
	}
	ps := getGossipsub(t.Context(), getDefaultHosts(t, 1)[0], opts...)
	n := &ruleNode{t: t, ps: ps, gs: ps.rt.(*GossipSubRouter)}
	n.do(func() {
		n.gs.mesh[ruleTopic] = make(map[peer.ID]struct{})
		for _, p := range peers {
			n.gs.peers[p] = GossipSubID_v12
			ps.peers[p] = newRpcQueue(1024)
		}
	})
	t.Cleanup(func() {
		n.do(func() {
			for _, p := range peers {
				delete(n.gs.peers, p)
				delete(ps.peers, p)
			}
		})
	})
	return n
}

// do runs f on the router's event loop.
func (n *ruleNode) do(f func()) {
	done := make(chan struct{})
	select {
	case n.ps.eval <- func() { defer close(done); f() }:
		<-done
	case <-n.ps.ctx.Done():
	}
}

// offer has p announce the ids and returns those asked of p at once.
func (n *ruleNode) offer(p peer.ID, mids ...string) (asked []string) {
	topic := ruleTopic
	n.do(func() {
		for _, w := range n.gs.handleIHave(p, &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &topic, MessageIDs: mids}}}) {
			asked = append(asked, w.MessageIDs...)
		}
	})
	return asked
}

// retried returns the ids in the IWANTs queued to p by a timer or a parked peer's announcement.
func (n *ruleNode) retried(p peer.ID) (mids []string) {
	n.do(func() {
		q := n.ps.peers[p]
		for q.queue.Len() > 0 {
			rpc, err := q.Pop(n.t.Context())
			if err != nil {
				n.t.Error(err)
				return
			}
			for _, w := range rpc.GetControl().GetIwant() {
				mids = append(mids, w.MessageIDs...)
			}
		}
	})
	return mids
}

// deliver has the message mid arrive from p, as handleIncomingRPC takes it: a copy of a message already
// seen ends at shouldPush.
func (n *ruleNode) deliver(p peer.ID, mid string) {
	topic := ruleTopic
	n.do(func() {
		msg := &Message{Message: &pb.Message{Data: []byte(mid), Topic: &topic}, ReceivedFrom: p}
		if !n.ps.shouldPush(msg) {
			if !n.ps.seenMessage(mid) {
				n.t.Errorf("%s from %s refused before it was seen", mid, p)
			}
			return
		}
		n.gs.Preprocess(p, []*Message{msg})
		n.ps.markSeen(mid)
	})
}

func (n *ruleNode) stat() RequestRulesStat {
	s, ok := n.ps.RequestRulesStats()
	if !ok {
		n.t.Fatal("no request rules")
	}
	return s
}

func (n *ruleNode) want(what string, got []string, want ...string) {
	n.t.Helper()
	if !slices.Equal(got, want) {
		n.t.Errorf("%s: %q, want %q", what, got, want)
	}
}

// answers has p answer k requests, each after d. Each request comes in a heartbeat of its own, and p isn't
// parked for the answers past its deadline.
func (n *ruleNode) answers(p peer.ID, tag string, k int, d time.Duration) {
	n.t.Helper()
	for i := range k {
		mid := fmt.Sprintf("%s-%d", tag, i)
		n.want("a first request", n.offer(p, mid), mid)
		time.Sleep(d)
		n.deliver(p, mid)
		n.do(func() { n.gs.clearIHaveCounters(); delete(n.gs.parkedUntil, p) })
	}
}

func windowRules() *RequestRules {
	return &RequestRules{Quantile: 0.8, Floor: 200 * time.Millisecond, Ceiling: 3 * time.Second}
}

func TestRequestRulesMeasuredWindow(t *testing.T) {
	window := func(n *ruleNode, p peer.ID) (w time.Duration, own bool) {
		n.do(func() { w, own = n.gs.windowFor(p, ruleTopic) })
		return w, own
	}
	t.Run("estimates", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, windowRules(), "slow", "new", "fast", "silent")
			if w, own := window(n, "slow"); w != 200*time.Millisecond || own {
				t.Errorf("before any response: %v (own %v), want the discipline's 200ms", w, own)
			}
			n.answers("slow", "s", requestMinSamples-1, 700*time.Millisecond)
			if _, own := window(n, "slow"); own {
				t.Errorf("own estimate after %d responses", requestMinSamples-1)
			}
			n.answers("slow", "last", 1, 700*time.Millisecond)
			w, own := window(n, "slow")
			if !own || w < 600*time.Millisecond || w > 800*time.Millisecond {
				t.Errorf("a peer that takes 700ms: window %v (own %v)", w, own)
			}
			if g, own := window(n, "new"); own || g < 600*time.Millisecond || g > 800*time.Millisecond {
				t.Errorf("a peer with no response: %v (own %v), want the estimate over all peers", g, own)
			}
			n.answers("fast", "f", 20, 5*time.Millisecond)
			if w, own := window(n, "fast"); !own || w != 200*time.Millisecond {
				t.Errorf("a peer that takes 5ms: %v (own %v), want the floor", w, own)
			}
			n.do(func() { n.gs.reqRules.peers["silent"] = &responseQuantile{est: time.Hour, n: 99} })
			if w, _ := window(n, "silent"); w != 3*time.Second {
				t.Errorf("an estimate of an hour: %v, want the ceiling", w)
			}
		})
	})
	t.Run("the retry and the parking deadline follow the window", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, windowRules(), "a", "b")
			n.do(func() { n.gs.reqRules.peers["a"] = &responseQuantile{est: 500 * time.Millisecond, n: 99} })
			n.want("first request", n.offer("a", "m"), "m")
			n.want("a second announcer in the window", n.offer("b", "m"))
			time.Sleep(490 * time.Millisecond)
			n.want("before a's window ends", n.retried("b"))
			time.Sleep(20 * time.Millisecond)
			n.want("after a's window", n.retried("b"), "m")
			parked := func() (is bool) { n.do(func() { is = n.gs.peerParked("a") }); return is }
			time.Sleep(480 * time.Millisecond) // 990ms
			if parked() {
				t.Error("a is parked before twice its window")
			}
			time.Sleep(20 * time.Millisecond)
			if !parked() {
				t.Error("a isn't parked after twice its window")
			}
		})
	})
	t.Run("an answer that comes after another peer's counts", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, windowRules(), "a", "b")
			n.want("first request", n.offer("a", "m"), "m")
			n.offer("b", "m")
			time.Sleep(250 * time.Millisecond)
			n.want("retry", n.retried("b"), "m")
			n.deliver("b", "m")
			time.Sleep(150 * time.Millisecond)
			n.deliver("a", "m")
			n.deliver("a", "m") // a third copy answers nothing
			if s := n.stat(); s.Responses != 2 || s.Late != 1 {
				t.Errorf("%d responses, %d late; want 2 and 1", s.Responses, s.Late)
			}
			big := strings.Repeat("x", 100_001)
			n.want("a request for a larger message", n.offer("b", big), big)
			time.Sleep(700 * time.Millisecond)
			n.deliver("b", big)
			var want RequestRulesStat
			want.Answers[0][0], want.Answers[0][4], want.Answers[2][6] = 1, 1, 1 // 50 and 400ms; 700ms
			if got := n.stat().Answers; got != want.Answers {
				t.Errorf("answers by size and time %v, want %v", got, want.Answers)
			}
			var est time.Duration
			n.do(func() { est = n.gs.reqRules.peers["a"].est })
			if est != 400*time.Millisecond {
				t.Errorf("a's estimate %v, want the 400ms its answer took", est)
			}
		})
	})
	t.Run("off, both clocks stay fixed", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, &RequestRules{}, "a")
			n.answers("a", "s", 20, 350*time.Millisecond)
			n.want("request", n.offer("a", "m"), "m")
			n.do(func() {
				if w, p := n.gs.iwantWindowOf("m"), n.gs.promiseWait("m"); w != 200*time.Millisecond || p != 400*time.Millisecond {
					t.Errorf("window %v, deadline %v; want 200ms and 400ms", w, p)
				}
			})
		})
	})
}

func TestRequestRulesParkedOffers(t *testing.T) {
	park := func(n *ruleNode, ps ...peer.ID) {
		n.do(func() {
			for _, p := range ps {
				n.gs.parkedUntil[p] = time.Now().Add(30 * time.Second)
			}
		})
	}
	synctestTest(t, func(t *testing.T) {
		off := newRuleNode(t, nil, "a")
		park(off, "a")
		off.want("off: a parked peer's announcement", off.offer("a", "m"))
		off.want("off: a parked peer's announcement, later", off.retried("a"))
		off.do(func() {
			if len(off.gs.offerTable["m"]) != 0 {
				t.Error("off: a parked peer's offer is stored")
			}
		})

		n := newRuleNode(t, &RequestRules{ParkedOffers: true}, "a", "b", "c")
		park(n, "a", "c")
		n.want("the only announcer is parked: at once", n.offer("a", "m"))
		n.want("the only announcer is parked", n.retried("a"), "m")
		n.offer("c", "m")
		n.want("a second parked announcer in the window", n.retried("c"))
		n.offer("b", "m")
		time.Sleep(210 * time.Millisecond)
		n.want("a peer that isn't parked comes first", n.retried("b"), "m")
		time.Sleep(210 * time.Millisecond)
		n.want("b again rather than a parked peer", n.retried("b"), "m")
		n.want("the parked peers meanwhile", append(n.retried("a"), n.retried("c")...))
		time.Sleep(210 * time.Millisecond) // b is parked by now: its deadline was 400ms after the first request
		n.want("all three are parked: the one not asked yet", n.retried("c"), "m")
		time.Sleep(210 * time.Millisecond)
		n.want("then the one asked longest ago", n.retried("a"), "m")
		if s := n.stat(); s.ParkedOffers != 2 || s.ParkedAsked != 3 {
			t.Errorf("%d offers of parked peers, %d requests to them; want 2 and 3", s.ParkedOffers, s.ParkedAsked)
		}
	})
}

func TestRequestRulesRetryChecks(t *testing.T) {
	first := func(t *testing.T) *ruleNode {
		n := newRuleNode(t, &RequestRules{RetryChecks: true}, "a", "b")
		n.want("first request", n.offer("a", "m"), "m")
		n.offer("b", "m")
		return n
	}
	t.Run("a peer that disconnected", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := first(t)
			n.do(func() { n.gs.OnClosedOutboundStream("b"); n.gs.peers["b"] = GossipSubID_v12 })
			n.do(func() {
				if _, ok := n.gs.offerTable["m"]["b"]; ok || n.gs.offerByPeer["b"] != 0 {
					t.Error("the offers of a peer that disconnected are kept")
				}
				delete(n.gs.peers, "a") // gone, its offer still there
			})
			time.Sleep(210 * time.Millisecond)
			n.want("retry", append(n.retried("a"), n.retried("b")...))
			if s := n.stat(); s.GoneOffers != 1 || s.StoppedGone != 1 {
				t.Errorf("%d offers dropped, %d retries stopped; want 1 and 1", s.GoneOffers, s.StoppedGone)
			}
		})
	})
	t.Run("a peer below the threshold", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := first(t)
			n.do(func() { n.gs.gossipThreshold = 1 })
			time.Sleep(210 * time.Millisecond)
			n.want("retry", append(n.retried("a"), n.retried("b")...))
			if s := n.stat(); s.StoppedScore != 2 {
				t.Errorf("%d stopped by the score, want 2", s.StoppedScore)
			}
		})
	})
	t.Run("the limit of a heartbeat", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := first(t)
			var limit int
			n.do(func() { limit = n.gs.params.MaxIHaveLength; n.gs.iasked["a"], n.gs.iasked["b"] = limit, limit })
			time.Sleep(210 * time.Millisecond)
			n.want("at the limit", append(n.retried("a"), n.retried("b")...))
			n.do(func() {
				if len(n.gs.offerTable["m"]) != 2 {
					t.Error("a stopped request lost its offers")
				}
				n.gs.clearIHaveCounters()
				n.gs.sweepRequests()
			})
			n.want("once the heartbeat reset the limit", n.retried("b"), "m")
			if s := n.stat(); s.StoppedLimit != 2 || s.Waited != 1 {
				t.Errorf("%d stopped, %d waited; want 2 and 1", s.StoppedLimit, s.Waited)
			}
		})
	})
	t.Run("an announcement of more ids than the limit leaves", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, &RequestRules{RetryChecks: true}, "a")
			n.do(func() { n.gs.iasked["a"] = n.gs.params.MaxIHaveLength - 2 })
			mids := strings.Fields("m1 m2 m3 m4 m5")
			got := n.offer("a", mids...)
			if len(got) != 2 {
				t.Fatalf("asked for %d ids, want 2", len(got))
			}
			n.do(func() { n.gs.clearIHaveCounters(); n.gs.sweepRequests() })
			got = append(got, n.retried("a")...)
			slices.Sort(got)
			n.want("all of them after the heartbeat", got, mids...)
		})
	})
	t.Run("off, a retry looks at none of them", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			n := newRuleNode(t, &RequestRules{}, "a")
			n.want("first request", n.offer("a", "m"), "m")
			n.do(func() { n.gs.iasked["a"] = n.gs.params.MaxIHaveLength; n.gs.gossipThreshold = 1 })
			time.Sleep(210 * time.Millisecond)
			n.want("retry", n.retried("a"), "m")
		})
	})
}

// TestOfferTableCountsTimerRetries: only the asks that a timer sends count as retries, not a first ask
// that a parked peer's announcement or the heartbeat's reset of a limit lets out.
func TestOfferTableCountsTimerRetries(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, &RequestRules{ParkedOffers: true, RetryChecks: true}, "a", "b")
		var retries atomic.Int64
		n.do(func() {
			n.gs.offerRetryCtr = &retries
			n.gs.parkedUntil["a"] = time.Now().Add(30 * time.Second)
			n.gs.iasked["b"] = n.gs.params.MaxIHaveLength - 1
		})
		n.offer("a", "m1")
		n.want("the first request to a parked peer", n.retried("a"), "m1")
		asked := n.offer("b", "m2", "m3")
		if len(asked) != 1 {
			t.Fatalf("asked b for %q, want one id", asked)
		}
		n.do(func() { n.gs.clearIHaveCounters(); n.gs.sweepRequests() })
		asked = append(asked, n.retried("b")...)
		slices.Sort(asked)
		n.want("the first requests to b, one of them after the limit's reset", asked, "m2", "m3")
		if got := retries.Load(); got != 0 {
			t.Errorf("%d first requests counted as retries", got)
		}
		time.Sleep(210 * time.Millisecond)
		n.want("a's timer", n.retried("a"), "m1")
		asked = n.retried("b")
		slices.Sort(asked)
		n.want("b's timers", asked, "m2", "m3")
		if got := retries.Load(); got != 3 {
			t.Errorf("%d retries counted, want 3", got)
		}
	})
}

func TestRequestRulesReplaceFailed(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("on=%v", on), func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				var peers []peer.ID
				for i := range OfferPerID + 2 {
					peers = append(peers, peer.ID(fmt.Sprintf("p%02d", i)))
				}
				n := newRuleNode(t, &RequestRules{ReplaceFailed: on, ParkedOffers: true}, peers...)
				for _, p := range peers[:OfferPerID] {
					n.offer(p, "m")
				}
				has := func(p peer.ID) (ok bool) { n.do(func() { _, ok = n.gs.offerTable["m"][p] }); return ok }
				next, last := peers[OfferPerID], peers[OfferPerID+1]
				n.offer(next, "m")
				if has(next) {
					t.Fatal("no peer has failed yet: the bound should hold")
				}
				time.Sleep(410 * time.Millisecond) // p00, asked first, is past its deadline
				n.offer(next, "m")
				if has(next) != on || has(peers[0]) == on {
					t.Errorf("the new announcer is stored: %v, the one that failed: %v", has(next), has(peers[0]))
				}
				n.do(func() {
					if got := len(n.gs.offerTable["m"]); got != OfferPerID {
						t.Errorf("%d offers, want %d", got, OfferPerID)
					}
					if got := n.gs.offerByPeer[peers[0]]; got != map[bool]int{true: 0, false: 1}[on] {
						t.Errorf("p00 counts %d offers", got)
					}
					n.gs.parkedUntil[last] = time.Now().Add(time.Minute)
				})
				time.Sleep(400 * time.Millisecond)
				n.offer(last, "m")
				if has(last) {
					t.Error("a parked announcer took a place")
				}
			})
		})
	}
}

func TestOfferTableWithoutIDBound(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		var peers []peer.ID
		for i := range OfferPerID + 4 {
			peers = append(peers, peer.ID(fmt.Sprintf("p%02d", i)))
		}
		n := newRuleNode(t, &RequestRules{ReplaceFailed: true, ParkedOffers: true}, peers...)
		if err := WithoutOfferIDBound()(n.ps); err != nil {
			t.Fatal(err)
		}
		if err := WithOfferPeerBound(1)(n.ps); err != nil {
			t.Fatal(err)
		}
		for _, p := range peers[:OfferPerID+1] {
			n.offer(p, "m")
		}
		time.Sleep(410 * time.Millisecond) // p00 is past its deadline, and still keeps its place
		for _, p := range peers {
			n.offer(p, "m")
			n.offer(p, "m2")
		}
		n.do(func() {
			if got := len(n.gs.offerTable["m"]); got != len(peers) {
				t.Errorf("%d offers of m, want all %d", got, len(peers))
			}
			if got := len(n.gs.offerTable["m2"]); got != 0 {
				t.Errorf("%d offers of m2 past the bound per peer", got)
			}
		})
		if s := n.stat(); s.Replaced != 0 {
			t.Errorf("%d offers replaced, want none", s.Replaced)
		}
	})
	synctestTest(t, func(t *testing.T) {
		if err := WithoutOfferIDBound()(getGossipsub(t.Context(), getDefaultHosts(t, 1)[0])); err == nil {
			t.Error("accepted without the offer table")
		}
	})
}

func TestRequestRulesRefuseBadSettings(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		base := newRuleNode(t, nil).ps
		for _, r := range []RequestRules{{Quantile: 1, Floor: 1, Ceiling: 1}, {Quantile: -0.5, Floor: 1, Ceiling: 1}, {Quantile: 0.8}, {Quantile: 0.8, Floor: 2, Ceiling: 1}} {
			if err := WithRequestRules(r)(base); err == nil {
				t.Errorf("%+v accepted", r)
			}
		}
		if err := WithRequestRules(RequestRules{})(getGossipsub(t.Context(), getDefaultHosts(t, 1)[0])); err == nil {
			t.Error("accepted without the discipline, the offer table and the park")
		}
	})
}

// TestRequestWindowsByTopic checks the split of the requests by topic: a first request, and the retry
// that follows it, which is a request for an id asked for before.
func TestRequestWindowsByTopic(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		n := newRuleNode(t, windowRules(), "a", "b")
		n.do(func() {
			n.gs.reqRules.peers["a"] = &responseQuantile{est: 500 * time.Millisecond, n: requestMinSamples}
		})
		n.want("first request", n.offer("a", "m"), "m")
		n.offer("b", "m")
		time.Sleep(510 * time.Millisecond)
		n.want("retry", n.retried("b"), "m")
		want := RequestWindowStat{Requests: 2, Again: 1, Own: 1}
		want.Windows[0], want.Windows[4] = 1, 1 // b's 200 ms, a's 500 ms
		if got := n.ps.RequestWindowsByTopic(); len(got) != 1 || got[ruleTopic] != want {
			t.Errorf("requests by topic %+v, want %+v for %q", got, want, ruleTopic)
		}
		if s := n.stat(); s.Windows != want.Windows || s.OwnEstimate != 1 {
			t.Errorf("requests over all topics %v, %d with the peer's own estimate", s.Windows, s.OwnEstimate)
		}
		if got := newRuleNode(t, nil).ps.RequestWindowsByTopic(); got != nil {
			t.Errorf("without the rules: %v", got)
		}
	})
}
