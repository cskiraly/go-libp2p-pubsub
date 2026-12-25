package pubsub

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// onLoopOf runs f on ps's event loop and waits for it, as the router's maps may be touched only
// there. A t.Fatal in f ends the event loop's goroutine, so the test stops there too.
func onLoopOf(t *testing.T, ps *PubSub, f func()) {
	t.Helper()
	done := make(chan struct{})
	select {
	case ps.eval <- func() { defer close(done); f() }:
	case <-ps.ctx.Done():
		t.Fatal("pubsub closed")
	}
	<-done
	if t.Failed() {
		t.FailNow()
	}
}

// ihaveOf is a control message announcing mids in topic.
func ihaveOf(topic string, mids ...string) *pb.ControlMessage {
	return &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &topic, MessageIDs: mids}}}
}

// askedIDs flattens handleIHave's answer.
func askedIDs(iwant []*pb.ControlIWant) []string {
	var ids []string
	for _, w := range iwant {
		ids = append(ids, w.GetMessageIDs()...)
	}
	return ids
}

// disciplinedNode is one node subscribed to topic, with opts, for driving its router by hand: the
// peers its tests announce from are made-up ids, never connected, so every ask is dropped at the
// send and only the router's records show it.
func disciplinedNode(t *testing.T, ctx context.Context, topic string, opts ...Option) (*PubSub, *GossipSubRouter) {
	t.Helper()
	hosts := getDefaultHosts(t, 1)
	ps := getGossipsub(ctx, hosts[0], opts...)
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond) // let the join reach the router
	return ps, ps.rt.(*GossipSubRouter)
}

// TestIWantDisciplineOptions checks the options' preconditions: each needs the option it builds
// on, given first, and sane values.
func TestIWantDisciplineOptions(t *testing.T) {
	var ctr atomic.Int64
	hook := func(string, OfferOutcome) {}
	for _, c := range []struct {
		name string
		opts []Option
		ok   bool
	}{
		{"discipline", []Option{WithIWantDiscipline(200 * time.Millisecond)}, true},
		{"zero window", []Option{WithIWantDiscipline(0)}, false},
		{"park alone", []Option{WithIHaveCommitmentPark(1, time.Second, time.Second, nil, nil)}, false},
		{"park first", []Option{WithIHaveCommitmentPark(1, time.Second, time.Second, nil, nil), WithIWantDiscipline(time.Second)}, false},
		{"park k 0", []Option{WithIWantDiscipline(time.Second), WithIHaveCommitmentPark(0, time.Second, time.Second, nil, nil)}, false},
		{"park no ttl", []Option{WithIWantDiscipline(time.Second), WithIHaveCommitmentPark(1, time.Second, 0, nil, nil)}, false},
		{"park no promise", []Option{WithIWantDiscipline(time.Second), WithIHaveCommitmentPark(1, 0, time.Second, nil, nil)}, false},
		{"park", []Option{WithIWantDiscipline(time.Second), WithIHaveCommitmentPark(1, time.Second, time.Second, &ctr, &ctr)}, true},
		{"table alone", []Option{WithOfferTable(nil)}, false},
		{"table", []Option{WithIWantDiscipline(time.Second), WithOfferTable(&ctr)}, true},
		{"bound alone", []Option{WithIWantDiscipline(time.Second), WithOfferPeerBound(3)}, false},
		{"bound 0", []Option{WithIWantDiscipline(time.Second), WithOfferTable(nil), WithOfferPeerBound(0)}, false},
		{"bound", []Option{WithIWantDiscipline(time.Second), WithOfferTable(nil), WithOfferPeerBound(3)}, true},
		{"outcomes alone", []Option{WithIWantDiscipline(time.Second), WithOfferOutcomes(hook)}, false},
		{"outcomes", []Option{WithIWantDiscipline(time.Second), WithOfferTable(nil), WithOfferOutcomes(hook)}, true},
		{"pace", []Option{WithPacedGossip(time.Millisecond, 0)}, true},
		{"pace no tick", []Option{WithPacedGossip(0, 0)}, false},
		{"pace negative age", []Option{WithPacedGossip(time.Millisecond, -time.Millisecond)}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The options are applied in order, as NewPubSub does, up to the first error.
			ps := &PubSub{rt: &GossipSubRouter{}}
			var err error
			for _, opt := range c.opts {
				if err = opt(ps); err != nil {
					break
				}
			}
			if (err == nil) != c.ok {
				t.Fatalf("err %v, want ok %v", err, c.ok)
			}
		})
	}
	if err := WithIWantDiscipline(time.Second)(&PubSub{rt: &FloodSubRouter{}}); err == nil {
		t.Fatal("the discipline took a floodsub router")
	}
}

// TestIHaveStockAsksEveryAnnouncer pins what the discipline changes: without it, two peers'
// IHAVEs for one id draw an IWANT each, and the router keeps none of the discipline's state.
func TestIHaveStockAsksEveryAnnouncer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "stock")
		onLoopOf(t, ps, func() {
			if gs.iwantAsked != nil || gs.offerTable != nil || gs.iwantPromised != nil || gs.paced != nil {
				t.Fatal("the discipline's state exists without its options")
			}
			a := askedIDs(gs.handleIHave(peer.ID("p1"), ihaveOf("stock", "m1")))
			b := askedIDs(gs.handleIHave(peer.ID("p2"), ihaveOf("stock", "m1")))
			if fmt.Sprint(a, b) != "[m1] [m1]" {
				t.Fatalf("stock asks %v and %v, want m1 of both", a, b)
			}
		})
	})
}

// TestIWantDisciplineOneAskPerWindow: a second announcer of an id is not asked while the first ask
// is in its window, and is once the window has passed.
func TestIWantDisciplineOneAskPerWindow(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond))
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(peer.ID("p1"), ihaveOf("d", "m1", "m2"))); len(got) != 2 {
				t.Fatalf("first announcer: asked %v, want m1 and m2", got)
			}
			if got := askedIDs(gs.handleIHave(peer.ID("p2"), ihaveOf("d", "m1", "m3"))); fmt.Sprint(got) != "[m3]" {
				t.Fatalf("second announcer within the window: asked %v, want m3 alone", got)
			}
			if gs.iasked[peer.ID("p2")] != 1 {
				t.Fatalf("second announcer's allowance charged %d, want 1", gs.iasked[peer.ID("p2")])
			}
		})
		time.Sleep(199 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(peer.ID("p3"), ihaveOf("d", "m1"))); len(got) != 0 {
				t.Fatalf("just inside the window: asked %v, want nothing", got)
			}
		})
		time.Sleep(time.Millisecond)
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(peer.ID("p3"), ihaveOf("d", "m1"))); fmt.Sprint(got) != "[m1]" {
				t.Fatalf("after the window: asked %v, want m1", got)
			}
		})
	})
}

// TestIWantDisciplineSeenNotAsked: an id in the seen cache is neither asked nor recorded.
func TestIWantDisciplineSeenNotAsked(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(nil))
		onLoopOf(t, ps, func() {
			ps.seenMessages.Add("m1")
			if got := askedIDs(gs.handleIHave(peer.ID("p1"), ihaveOf("d", "m1"))); len(got) != 0 {
				t.Fatalf("asked %v for a seen id", got)
			}
			if len(gs.offerTable) != 0 || len(gs.iwantAsked) != 0 {
				t.Fatalf("a seen id recorded: offers %v, asks %v", gs.offerTable, gs.iwantAsked)
			}
		})
	})
}

// TestOfferTableRetriesNextAnnouncer: one window after an ask, the retry timer asks the announcer
// not yet tried; once all are tried, the one tried longest ago; and a delivery stops it.
func TestOfferTableRetriesNextAnnouncer(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var retries atomic.Int64
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(&retries))
		p1, p2 := peer.ID("p1"), peer.ID("p2")
		onLoopOf(t, ps, func() {
			gs.handleIHave(p1, ihaveOf("d", "m1"))
			gs.handleIHave(p2, ihaveOf("d", "m1"))
			if len(gs.offerTable["m1"]) != 2 || len(gs.offerTried["m1"]) != 1 {
				t.Fatalf("after two announcers: table %v, tried %v", gs.offerTable["m1"], gs.offerTried["m1"])
			}
			if _, ok := gs.offerTried["m1"][p1]; !ok {
				t.Fatal("the first announcer isn't recorded as tried")
			}
		})
		time.Sleep(206 * time.Millisecond) // the window and the retry's 5 ms
		onLoopOf(t, ps, func() {
			if retries.Load() != 1 || len(gs.offerTried["m1"]) != 2 {
				t.Fatalf("after one window: %d retries, tried %v; want 1 and both", retries.Load(), gs.offerTried["m1"])
			}
			if gs.iasked[p2] != 1 {
				t.Fatalf("the retry charged p2's allowance %d, want 1", gs.iasked[p2])
			}
		})
		time.Sleep(205 * time.Millisecond)
		var lap time.Time
		onLoopOf(t, ps, func() {
			if retries.Load() != 2 {
				t.Fatalf("after two windows: %d retries, want 2", retries.Load())
			}
			lap = gs.offerTried["m1"][p1]
			if !lap.After(gs.offerTried["m1"][p2]) {
				t.Fatal("the second lap didn't ask p1, the announcer tried longest ago")
			}
			gs.iwantDelivered("m1")
			if gs.offerTable["m1"] != nil || gs.offerTried["m1"] != nil || gs.offerByPeer[p1] != 0 || gs.offerByPeer[p2] != 0 {
				t.Fatalf("a delivered id stays: table %v, tried %v, counts %v", gs.offerTable["m1"], gs.offerTried["m1"], gs.offerByPeer)
			}
		})
		time.Sleep(time.Second)
		if retries.Load() != 2 {
			t.Fatalf("retried a delivered id: %d retries", retries.Load())
		}
	})
}

// TestOfferTableBounds: a peer at its bound isn't recorded for another id, an id with OfferPerID
// announcers takes no more, and the outcome hook sees each.
func TestOfferTableBounds(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var outcomes [3]int
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(nil),
			WithOfferPeerBound(2), WithOfferOutcomes(func(_ string, o OfferOutcome) { outcomes[o]++ }))
		onLoopOf(t, ps, func() {
			gs.handleIHave(peer.ID("p0"), ihaveOf("d", "a", "b", "c"))
			if outcomes != [3]int{2, 1, 0} || gs.offerByPeer[peer.ID("p0")] != 2 || gs.offerTable["c"] != nil {
				t.Fatalf("per-peer bound 2: outcomes %v, count %d, table of c %v", outcomes, gs.offerByPeer[peer.ID("p0")], gs.offerTable["c"])
			}
			// A refresh of a recorded pair is no new outcome.
			gs.handleIHave(peer.ID("p0"), ihaveOf("d", "a"))
			if outcomes != [3]int{2, 1, 0} {
				t.Fatalf("a refresh counted: outcomes %v", outcomes)
			}
			for i := 0; i <= OfferPerID; i++ {
				gs.handleIHave(peer.ID(fmt.Sprintf("q%02d", i)), ihaveOf("d", "z"))
			}
			if len(gs.offerTable["z"]) != OfferPerID || outcomes != [3]int{2 + OfferPerID, 1, 1} {
				t.Fatalf("per-id bound %d: %d announcers, outcomes %v", OfferPerID, len(gs.offerTable["z"]), outcomes)
			}
		})
	})
}

// TestOfferTableRefusedAtPeerBound: an id that the table refuses because its announcer is at the
// bound isn't asked for, so it leaves nothing behind, while an offer the table holds is renewed at
// the bound too.
func TestOfferTableRefusedAtPeerBound(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(nil), WithOfferPeerBound(2))
		p1, p2 := peer.ID("p1"), peer.ID("p2")
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(p1, ihaveOf("d", "a", "b", "c"))); len(got) != 2 || slices.Contains(got, "c") {
				t.Fatalf("asked %v of a peer with room for a and b", got)
			}
			if got := askedIDs(gs.handleIHave(p2, ihaveOf("d", "c"))); fmt.Sprint(got) != "[c]" {
				t.Fatalf("asked %v of a peer below its bound, want c", got)
			}
			gs.iwantDelivered("c")
		})
		time.Sleep(offerTTL / 2)
		onLoopOf(t, ps, func() { gs.handleIHave(p1, ihaveOf("d", "a")) })
		time.Sleep(offerTTL/2 + 2*GossipSubHeartbeatInterval)
		onLoopOf(t, ps, func() {
			if _, kept := gs.offerTable["a"][p1]; !kept || len(gs.offerTable) != 1 {
				t.Fatalf("want only the renewed offer of a, got %v", gs.offerTable)
			}
		})
		time.Sleep(offerTTL)
		onLoopOf(t, ps, func() {
			if len(gs.offerTable) != 0 || len(gs.offerTried) != 0 || gs.offerByPeer[p1] != 0 {
				t.Fatalf("after the TTL: table %v, tried %v, count %d", gs.offerTable, gs.offerTried, gs.offerByPeer[p1])
			}
		})
	})
}

// TestOfferTableAgesOut: an entry older than offerTTL goes at a heartbeat.
func TestOfferTableAgesOut(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(nil))
		onLoopOf(t, ps, func() { gs.handleIHave(peer.ID("p1"), ihaveOf("d", "m1")) })
		time.Sleep(offerTTL + 2*GossipSubHeartbeatInterval)
		onLoopOf(t, ps, func() {
			if len(gs.offerTable) != 0 || len(gs.offerTried) != 0 || gs.offerByPeer[peer.ID("p1")] != 0 || len(gs.iwantAsked) != 0 {
				t.Fatalf("after the TTL: table %v, tried %v, counts %v, asks %v", gs.offerTable, gs.offerTried, gs.offerByPeer, gs.iwantAsked)
			}
		})
	})
}

// TestCommitmentParkParksAfterBreak: an ask unanswered at its promise's deadline is a break, k = 1
// break parks the peer, its IHAVEs are then ignored without counting toward its limit, and the park
// ends after its TTL. A promise kept by a delivery is not charged.
func TestCommitmentParkParksAfterBreak(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var breaks, parks atomic.Int64
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond),
			WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &breaks, &parks))
		p1, p2 := peer.ID("p1"), peer.ID("p2")
		onLoopOf(t, ps, func() {
			gs.handleIHave(p1, ihaveOf("d", "m1"))
			gs.handleIHave(p2, ihaveOf("d", "m2"))
			gs.iwantDelivered("m2") // p2 kept its promise
		})
		time.Sleep(399 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if breaks.Load() != 0 || gs.peerParked(p1) {
				t.Fatalf("before the deadline: %d breaks, parked %v", breaks.Load(), gs.peerParked(p1))
			}
		})
		time.Sleep(2 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if breaks.Load() != 1 || parks.Load() != 1 || !gs.peerParked(p1) || gs.peerParked(p2) {
				t.Fatalf("after the deadline: %d breaks, %d parks, p1 parked %v, p2 parked %v; want 1, 1, true, false",
					breaks.Load(), parks.Load(), gs.peerParked(p1), gs.peerParked(p2))
			}
			before := gs.peerhave[p1]
			if got := gs.handleIHave(p1, ihaveOf("d", "m3")); got != nil {
				t.Fatalf("a parked peer was asked: %v", got)
			}
			if gs.peerhave[p1] != before {
				t.Fatal("a parked peer's IHAVE counted toward its limit")
			}
		})
		time.Sleep(30 * time.Second)
		onLoopOf(t, ps, func() {
			if gs.peerParked(p1) {
				t.Fatal("still parked after the TTL")
			}
			if got := askedIDs(gs.handleIHave(p1, ihaveOf("d", "m4"))); fmt.Sprint(got) != "[m4]" {
				t.Fatalf("after the park: asked %v, want m4", got)
			}
		})
	})
}

// TestCommitmentParkDisconnect: a disconnect closes the peer's open promises and no other peer's, and
// an ask after the peer is back is judged at its own deadline, not at the earlier ask's.
func TestCommitmentParkDisconnect(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var breaks atomic.Int64
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond),
			WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &breaks, nil))
		p1, p2 := peer.ID("p1"), peer.ID("p2")
		judged := func(when string, want int64, parked1, parked2 bool) {
			t.Helper()
			onLoopOf(t, ps, func() {
				if breaks.Load() != want || gs.peerParked(p1) != parked1 || gs.peerParked(p2) != parked2 {
					t.Fatalf("%s: %d breaks, p1 parked %v, p2 parked %v; want %d, %v, %v",
						when, breaks.Load(), gs.peerParked(p1), gs.peerParked(p2), want, parked1, parked2)
				}
			})
		}
		onLoopOf(t, ps, func() {
			gs.handleIHave(p1, ihaveOf("d", "m1"))
			gs.handleIHave(p2, ihaveOf("d", "m2"))
		})
		time.Sleep(50 * time.Millisecond)
		onLoopOf(t, ps, func() { gs.OnClosedOutboundStream(p1) })
		time.Sleep(160 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(p1, ihaveOf("d", "m1"))); fmt.Sprint(got) != "[m1]" {
				t.Fatalf("after the peer is back: asked %v, want m1", got)
			}
		})
		time.Sleep(191 * time.Millisecond)
		judged("401 ms after the first asks", 1, false, true)
		time.Sleep(208 * time.Millisecond)
		judged("399 ms after the second ask", 1, false, true)
		time.Sleep(2 * time.Millisecond)
		judged("401 ms after the second ask", 2, true, true)
	})
}

// TestCommitmentParkDisconnectOffers: with the offer table and no request rules, a peer that
// disconnected isn't asked at a retry, so no promise is opened for it and no break is counted. The
// other announcer is asked, and an announcement after the peer is back counts as a new offer.
func TestCommitmentParkDisconnectOffers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var breaks atomic.Int64
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond), WithOfferTable(nil),
			WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &breaks, nil))
		p1, p2 := peer.ID("p1"), peer.ID("p2")
		onLoopOf(t, ps, func() {
			gs.handleIHave(p1, ihaveOf("d", "alone"))
			gs.handleIHave(p2, ihaveOf("d", "both"))
			gs.handleIHave(p1, ihaveOf("d", "both"))
		})
		time.Sleep(50 * time.Millisecond)
		onLoopOf(t, ps, func() {
			gs.OnClosedOutboundStream(p1)
			if len(gs.offerTable["alone"]) != 0 || len(gs.offerTable["both"]) != 1 || gs.offerByPeer[p1] != 0 {
				t.Fatalf("after the disconnect: offers %v, p1's count %d; want p2's of both alone", gs.offerTable, gs.offerByPeer[p1])
			}
		})
		time.Sleep(200 * time.Millisecond)
		onLoopOf(t, ps, func() {
			for mid, peers := range gs.iwantPromised {
				if _, ok := peers[p1]; ok {
					t.Fatalf("a retry of %s opened a promise for the peer that disconnected", mid)
				}
			}
			if got := askedIDs(gs.handleIHave(p1, ihaveOf("d", "alone"))); fmt.Sprint(got) != "[alone]" || len(gs.offerTable["alone"]) != 1 {
				t.Fatalf("after the peer is back: asked %v, offers %v; want its new offer asked for", got, gs.offerTable["alone"])
			}
			gs.iwantDelivered("alone")
			gs.iwantDelivered("both")
		})
		time.Sleep(time.Second)
		onLoopOf(t, ps, func() {
			if breaks.Load() != 0 || gs.peerParked(p1) {
				t.Fatalf("%d breaks, p1 parked %v; want none", breaks.Load(), gs.peerParked(p1))
			}
		})
	})
}

// TestCommitmentParkKeepsDeadline: asking a peer again while its promise for the id is open keeps
// the first deadline, so a silent sole announcer asked every window is still judged.
func TestCommitmentParkKeepsDeadline(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var breaks atomic.Int64
		ps, gs := disciplinedNode(t, ctx, "d", WithIWantDiscipline(200*time.Millisecond),
			WithIHaveCommitmentPark(2, 400*time.Millisecond, 30*time.Second, &breaks, nil))
		p1 := peer.ID("p1")
		onLoopOf(t, ps, func() { gs.handleIHave(p1, ihaveOf("d", "m1")) })
		time.Sleep(250 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if got := askedIDs(gs.handleIHave(p1, ihaveOf("d", "m1"))); fmt.Sprint(got) != "[m1]" {
				t.Fatalf("after the window: asked %v, want m1", got)
			}
		})
		time.Sleep(151 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if breaks.Load() != 1 {
				t.Fatalf("at the first ask's deadline: %d breaks, want 1", breaks.Load())
			}
			if gs.peerParked(p1) {
				t.Fatal("parked after one break at k = 2")
			}
		})
	})
}
