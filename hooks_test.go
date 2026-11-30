package pubsub

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// recHooks records what the router hands its hooks. It claims the topics in topics, and takes the
// control ids that start with one of takes; the rest go back to the router.
type recHooks struct {
	NopHooks
	topics map[string]bool
	takes  []string

	mu       sync.Mutex
	h        *HookHandle
	msgs     []recMsg
	offers   []string
	asks     []string
	holdings []string
	up, down []peer.ID
	beats    int
	subs     []recSub
	mesh     []recSub
	// log is msg, offers, asks and holdings for each call that took something, then mid at
	// EndAsks and end at EndRPC for an RPC in which one did (took).
	log  []string
	took bool
}

// note logs kind, a call that took something.
func (r *recHooks) note(kind string) {
	r.mu.Lock()
	r.log = append(r.log, kind)
	r.took = true
	r.mu.Unlock()
}

func (r *recHooks) EndAsks(peer.ID) {
	r.mu.Lock()
	if r.took {
		r.log = append(r.log, "mid")
	}
	r.mu.Unlock()
}

func (r *recHooks) EndRPC(peer.ID) {
	r.mu.Lock()
	if r.took {
		r.log = append(r.log, "end")
		r.took = false
	}
	r.mu.Unlock()
}

type recSub struct {
	p     peer.ID
	topic string
	on    bool
}

func (r *recHooks) Subscribed(p peer.ID, topic string, on bool) {
	r.mu.Lock()
	r.subs = append(r.subs, recSub{p, topic, on})
	r.mu.Unlock()
}

// Grafted and Pruned are recorded in mesh as subscriptions are: on for a graft, off for a prune.
func (r *recHooks) Grafted(p peer.ID, topic string, _ GraftCause) {
	r.mu.Lock()
	r.mesh = append(r.mesh, recSub{p, topic, true})
	r.mu.Unlock()
}

func (r *recHooks) Pruned(p peer.ID, topic string) {
	r.mu.Lock()
	r.mesh = append(r.mesh, recSub{p, topic, false})
	r.mu.Unlock()
}

type recMsg struct {
	from peer.ID
	data string
}

func (r *recHooks) Attach(h *HookHandle)     { r.mu.Lock(); r.h = h; r.mu.Unlock() }
func (r *recHooks) Claims(topic string) bool { return r.topics[topic] }

func (r *recHooks) Message(from peer.ID, msg *pb.Message) {
	r.mu.Lock()
	r.msgs = append(r.msgs, recMsg{from, string(msg.GetData())})
	r.mu.Unlock()
	r.note("msg")
}

// take moves the ids of ids that r takes into *got and returns the rest; a call that takes one is
// logged as kind.
func (r *recHooks) take(kind string, got *[]string, ids []string) []string {
	rest := ids[:0:0]
	for _, id := range ids {
		taken := false
		for _, pre := range r.takes {
			if strings.HasPrefix(id, pre) {
				taken = true
			}
		}
		if taken {
			r.mu.Lock()
			*got = append(*got, id)
			r.mu.Unlock()
		} else {
			rest = append(rest, id)
		}
	}
	if len(rest) < len(ids) {
		r.note(kind)
	}
	return rest
}

func (r *recHooks) Offers(_ peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	for _, e := range ihave {
		e.MessageIDs = r.take("offers", &r.offers, e.MessageIDs)
	}
	return ihave
}

func (r *recHooks) Asks(_ peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant {
	for _, e := range iwant {
		e.MessageIDs = r.take("asks", &r.asks, e.MessageIDs)
	}
	return iwant
}

func (r *recHooks) Holdings(_ peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	for _, e := range idontwant {
		e.MessageIDs = r.take("holdings", &r.holdings, e.MessageIDs)
	}
	return idontwant
}

func (r *recHooks) PeerUp(p peer.ID, _ protocol.ID) {
	r.mu.Lock()
	r.up = append(r.up, p)
	r.mu.Unlock()
}
func (r *recHooks) PeerDown(p peer.ID) { r.mu.Lock(); r.down = append(r.down, p); r.mu.Unlock() }
func (r *recHooks) Heartbeat()         { r.mu.Lock(); r.beats++; r.mu.Unlock() }

// handle is r's router handle.
func (r *recHooks) handle() *HookHandle { r.mu.Lock(); defer r.mu.Unlock(); return r.h }

// onLoop runs f on h's router loop and waits for it.
func onLoop(h *HookHandle, f func()) {
	ran := make(chan struct{})
	h.Do(func() { f(); close(ran) })
	<-ran
}

// send has h send rpc to p from its loop, and returns whether the queue took it.
func send(h *HookHandle, p peer.ID, rpc *RPC, done func(error)) bool {
	return sendErr(h, p, rpc, done) == nil
}

// sendErr is send's error.
func sendErr(h *HookHandle, p peer.ID, rpc *RPC, done func(error)) error {
	var err error
	onLoop(h, func() { err = h.Send(p, rpc, false, done) })
	return err
}

// want and have are control ids of the shapes the hooks in these tests take.
var (
	wantID = "WANT\x04" + strings.Repeat("g", 32) + "\x05\x00\x00\x00\x00\x00"
	haveID = "HAVE\x04" + strings.Repeat("g", 32) + "\x00\x01"
	have1  = "HAVE\x01" + strings.Repeat("g", 32) + "\x00\x01"
)

// subscribed has each of psubs join and subscribe to topic.
func subscribed(t *testing.T, topic string, psubs ...*PubSub) ([]*Topic, []*Subscription) {
	var tops []*Topic
	var subs []*Subscription
	for _, ps := range psubs {
		tp, err := ps.Join(topic)
		if err != nil {
			t.Fatal(err)
		}
		sub, err := tp.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		tops = append(tops, tp)
		subs = append(subs, sub)
	}
	return tops, subs
}

// The IWANT phase hands the hooks their asks; the stock handler answers the rest.
func TestHooksAsks(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		ha := &recHooks{}
		hb := &recHooks{takes: []string{"WANT\x04"}}
		var mu sync.Mutex
		var fromB []string // messages A received from B
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha), WithRawTracer(&mockRawTracer{
			onRecvRPC: func(rpc *RPC) {
				if rpc.from != hosts[1].ID() {
					return
				}
				mu.Lock()
				for _, m := range rpc.GetPublish() {
					fromB = append(fromB, string(m.GetData()))
				}
				mu.Unlock()
			},
		}))
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		tops, subs := subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)

		if err := tops[0].Publish(ctx, []byte("m1")); err != nil {
			t.Fatal(err)
		}
		m1, err := subs[1].Next(ctx) // B has m1, from A
		if err != nil {
			t.Fatal(err)
		}
		ok := send(ha.handle(), hosts[1].ID(), &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
			Iwant: []*pb.ControlIWant{{MessageIDs: []string{wantID, m1.ID}}},
		}}}, nil)
		if !ok {
			t.Fatal("A's queue to B refused the IWANT")
		}
		time.Sleep(time.Second)

		hb.mu.Lock()
		asks := append([]string(nil), hb.asks...)
		hb.mu.Unlock()
		if len(asks) != 1 || asks[0] != wantID {
			t.Fatalf("B's Asks got %q, want exactly the WANT id", asks)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(fromB) != 1 || fromB[0] != "m1" {
			t.Fatalf("A received %q from B, want exactly m1 (the stock answer)", fromB)
		}
	})
}

// The IDONTWANT and IHAVE phases hand the hooks their holdings and offers; the stock
// handlers keep the rest, and ask for nothing the hooks took.
func TestHooksHoldingsOffers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		ha := &recHooks{}
		hb := &recHooks{takes: []string{"HAVE\x04", "HAVE\x01"}}
		var mu sync.Mutex
		var asked []string // ids B asked A for
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha), WithRawTracer(&mockRawTracer{
			onRecvRPC: func(rpc *RPC) {
				mu.Lock()
				for _, w := range rpc.GetControl().GetIwant() {
					asked = append(asked, w.GetMessageIDs()...)
				}
				mu.Unlock()
			},
		}))
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)

		B := hosts[1].ID()
		if !send(ha.handle(), B, &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
			Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{haveID, "m2"}}},
			Ihave:     []*pb.ControlIHave{{TopicID: strPtr("t"), MessageIDs: []string{have1}}},
		}}}, nil) {
			t.Fatal("A's queue to B refused the RPC")
		}
		time.Sleep(time.Second)

		var unwantedM2, unwantedHave bool
		h := hb.handle()
		onLoop(h, func() {
			unwantedM2 = h.Unwanted(hosts[0].ID(), "m2")
			unwantedHave = h.Unwanted(hosts[0].ID(), haveID)
		})
		hb.mu.Lock()
		holdings, offers := append([]string(nil), hb.holdings...), append([]string(nil), hb.offers...)
		hb.mu.Unlock()
		if len(holdings) != 1 || holdings[0] != haveID {
			t.Fatalf("B's Holdings got %q, want exactly the HAVE id", holdings)
		}
		if !unwantedM2 || unwantedHave {
			t.Fatalf("B's unwanted ids from A: m2 %v, the HAVE id %v; want true, false", unwantedM2, unwantedHave)
		}
		if len(offers) != 1 || offers[0] != have1 {
			t.Fatalf("B's Offers got %q, want exactly the version 1 HAVE id", offers)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(asked) != 0 {
			t.Fatalf("B asked A for %q, want nothing", asked)
		}
	})
}

// A claimed topic's messages go to the hooks, and gossipsub doesn't forward them.
func TestHooksClaimedNotForwarded(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 3)
		hb := &recHooks{topics: map[string]bool{"t": true}}
		a := getGossipsub(ctx, hosts[0])
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		c := getGossipsub(ctx, hosts[2])
		connect(t, hosts[0], hosts[1])
		connect(t, hosts[1], hosts[2])
		tops, subs := subscribed(t, "t", a, b, c)
		time.Sleep(2 * time.Second)

		if err := tops[0].Publish(ctx, []byte("x")); err != nil {
			t.Fatal(err)
		}
		for i, sub := range subs[1:] {
			wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
			m, err := sub.Next(wctx)
			wcancel()
			if err == nil {
				t.Fatalf("host %d's subscription got %q, want nothing", i+1, m.GetData())
			}
		}
		hb.mu.Lock()
		defer hb.mu.Unlock()
		if len(hb.msgs) != 1 || hb.msgs[0] != (recMsg{hosts[0].ID(), "x"}) {
			t.Fatalf("B's Message got %v, want x from A once", hb.msgs)
		}
	})
}

// A claimed topic's message reaches the hooks on a node not subscribed to the topic:
// here the answer to an IWANT the node sent.
func TestHooksClaimedUnsubscribed(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{topics: map[string]bool{"t": true}}
		a := getGossipsub(ctx, hosts[0])
		getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		tops, subs := subscribed(t, "t", a)
		time.Sleep(2 * time.Second)

		if err := tops[0].Publish(ctx, []byte("x")); err != nil {
			t.Fatal(err)
		}
		x, err := subs[0].Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !send(hb.handle(), hosts[0].ID(), &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
			Iwant: []*pb.ControlIWant{{MessageIDs: []string{x.ID}}},
		}}}, nil) {
			t.Fatal("B's queue to A refused the IWANT")
		}
		time.Sleep(time.Second)
		hb.mu.Lock()
		defer hb.mu.Unlock()
		if len(hb.msgs) != 1 || hb.msgs[0] != (recMsg{hosts[0].ID(), "x"}) {
			t.Fatalf("B's Message got %v, want x from A once", hb.msgs)
		}
	})
}

// Send's admission and receipt.
func TestHooksSend(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{}
		got := make(chan struct{}, 4)
		getGossipsub(ctx, hosts[0], WithRawTracer(&mockRawTracer{
			onRecvRPC: func(rpc *RPC) {
				for _, e := range rpc.GetControl().GetIdontwant() {
					for _, id := range e.GetMessageIDs() {
						if id == "probe" {
							got <- struct{}{}
						}
					}
				}
			},
		}))
		getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		time.Sleep(2 * time.Second)

		h := hb.handle()
		var mu sync.Mutex
		var outcomes []error
		done := func(err error) { mu.Lock(); outcomes = append(outcomes, err); mu.Unlock() }
		probe := func(id string) *RPC {
			return &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{id}}},
			}}}
		}
		sent := probe("probe")
		if !send(h, hosts[0].ID(), sent, done) {
			t.Fatal("B's queue to A refused the RPC")
		}
		if err := sendErr(h, hosts[0].ID(), sent, done); err != ErrRPCQueued {
			t.Fatalf("a second Send of the same RPC: %v, want ErrRPCQueued", err)
		}
		if err := sendErr(h, peer.ID("nobody"), probe("lost"), done); err != ErrNoPeerQueue {
			t.Fatalf("Send to a peer with no queue: %v, want ErrNoPeerQueue", err)
		}
		if err := sendErr(h, hosts[0].ID(), probe(strings.Repeat("z", 2<<20)), done); err != ErrRPCTooLarge {
			t.Fatalf("Send of an RPC over the size limit: %v, want ErrRPCTooLarge", err)
		}
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatal("A never received the RPC")
		}
		time.Sleep(time.Second)
		mu.Lock()
		defer mu.Unlock()
		if len(outcomes) != 1 || outcomes[0] != nil {
			t.Fatalf("done got %v, want one nil", outcomes)
		}
	})
}

// PeerUp and PeerDown, once each.
func TestHooksPeerUpDown(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{}
		getGossipsub(ctx, hosts[0])
		getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		time.Sleep(2 * time.Second)
		if err := hosts[1].Network().ClosePeer(hosts[0].ID()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		hb.mu.Lock()
		defer hb.mu.Unlock()
		A := hosts[0].ID()
		if len(hb.up) != 1 || hb.up[0] != A || len(hb.down) != 1 || hb.down[0] != A {
			t.Fatalf("PeerUp %v, PeerDown %v; want A once each", hb.up, hb.down)
		}
	})
}

// Up is the peers PeerUp told of and PeerDown hasn't since, with their protocols.
func TestHooksUp(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{}
		getGossipsub(ctx, hosts[0])
		getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		up := func() map[peer.ID]protocol.ID {
			got := make(chan map[peer.ID]protocol.ID, 1)
			hb.mu.Lock()
			h := hb.h
			hb.mu.Unlock()
			h.Do(func() { got <- h.Up() })
			return <-got
		}
		if u := up(); len(u) != 0 {
			t.Fatalf("Up before any peer: %v", u)
		}
		connect(t, hosts[0], hosts[1])
		time.Sleep(2 * time.Second)
		A := hosts[0].ID()
		if u := up(); len(u) != 1 || u[A] != GossipSubID_v13 {
			t.Fatalf("Up with A connected: %v; want A on %s", u, GossipSubID_v13)
		}
		if err := hosts[1].Network().ClosePeer(A); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if u := up(); len(u) != 0 {
			t.Fatalf("Up after A left: %v", u)
		}
	})
}

// A peer below the gossip threshold has its offers and asks ignored before the hooks, and its
// holdings handed to them; above it, all three reach the hooks. Score and Thresholds read the
// router's.
func TestHooksGossipThreshold(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		A := hosts[0].ID()
		var mu sync.Mutex
		appScore := -50.0 // A's score at B, below the gossip threshold
		ha := &recHooks{}
		hb := &recHooks{takes: []string{"WANT\x04", "HAVE\x04", "HAVE\x01"}}
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha))
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb), WithPeerScore(
			&PeerScoreParams{
				AppSpecificScore: func(p peer.ID) float64 {
					mu.Lock()
					defer mu.Unlock()
					if p == A {
						return appScore
					}
					return 0
				},
				AppSpecificWeight: 1,
				DecayInterval:     DefaultDecayInterval,
				DecayToZero:       DefaultDecayToZero,
			},
			&PeerScoreThresholds{GossipThreshold: -10, PublishThreshold: -100, GraylistThreshold: -1000},
		))
		connect(t, hosts[0], hosts[1])
		subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)

		h := hb.handle()
		var score float64
		var th PeerScoreThresholds
		onLoop(h, func() { score, th = h.Score(A), h.Thresholds() })
		if score != -50 || th.GossipThreshold != -10 || th.PublishThreshold != -100 || th.GraylistThreshold != -1000 {
			t.Fatalf("B's Score of A %v, Thresholds %+v; want -50 and the thresholds B was given", score, th)
		}

		frame := func(n string) *RPC {
			return &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Ihave:     []*pb.ControlIHave{{TopicID: strPtr("t"), MessageIDs: []string{have1 + n}}},
				Iwant:     []*pb.ControlIWant{{MessageIDs: []string{wantID + n}}},
				Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{haveID + n}}},
			}}}
		}
		got := func() (offers, asks, holdings int) {
			hb.mu.Lock()
			defer hb.mu.Unlock()
			return len(hb.offers), len(hb.asks), len(hb.holdings)
		}
		if !send(ha.handle(), hosts[1].ID(), frame("1"), nil) {
			t.Fatal("A's queue to B refused the RPC")
		}
		time.Sleep(time.Second)
		if o, w, d := got(); o != 0 || w != 0 || d != 1 {
			t.Fatalf("below the gossip threshold, B's hooks got %d offers, %d asks, %d holdings; want 0, 0, 1", o, w, d)
		}

		mu.Lock()
		appScore = 0
		mu.Unlock()
		if !send(ha.handle(), hosts[1].ID(), frame("2"), nil) {
			t.Fatal("A's queue to B refused the RPC")
		}
		time.Sleep(time.Second)
		if o, w, d := got(); o != 1 || w != 1 || d != 2 {
			t.Fatalf("above the gossip threshold, B's hooks got %d offers, %d asks, %d holdings in all; want 1, 1, 2", o, w, d)
		}
	})
}

// Heartbeat runs at each heartbeat, and Do keeps its calls' order.
func TestHooksHeartbeatDo(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 1)
		hb := &recHooks{}
		getGossipsub(ctx, hosts[0], WithRouterHooks(hb))
		time.Sleep(3500 * time.Millisecond) // first beat at 100 ms, then one a second
		hb.mu.Lock()
		beats := hb.beats
		hb.mu.Unlock()
		if beats < 3 || beats > 4 {
			t.Fatalf("%d heartbeats in 3.5 s, want 3 or 4", beats)
		}

		h := hb.handle()
		const n = 200
		var order []int
		for i := range n {
			h.Do(func() { order = append(order, i) })
		}
		onLoop(h, func() {})
		if len(order) != n {
			t.Fatalf("%d of %d calls ran", len(order), n)
		}
		for i, v := range order {
			if v != i {
				t.Fatalf("call %d ran as %d: Do lost the order", v, i)
			}
		}
	})
}

// HookHandle.Subscribed follows the node's own subscription to a topic.
func TestHooksOwnSubscription(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 1)
		hb := &recHooks{}
		ps := getGossipsub(ctx, hosts[0], WithRouterHooks(hb))
		h := hb.handle()
		subscribedNow := func() (on bool) {
			onLoop(h, func() { on = h.Subscribed("t") })
			return on
		}
		if subscribedNow() {
			t.Fatal("subscribed to t before subscribing")
		}
		tops, subs := subscribed(t, "t", ps)
		if !subscribedNow() {
			t.Fatal("not subscribed to t after subscribing")
		}
		subs[0].Cancel()
		time.Sleep(10 * time.Millisecond)
		if subscribedNow() {
			t.Fatal("still subscribed to t after cancelling")
		}
		cancelRelay, err := tops[0].Relay()
		if err != nil {
			t.Fatal(err)
		}
		if !subscribedNow() {
			t.Fatal("not subscribed to t while relaying it")
		}
		cancelRelay()
		time.Sleep(10 * time.Millisecond)
		if subscribedNow() {
			t.Fatal("still subscribed to t after the relay's end")
		}
	})
}

// Subscribed reports each peer's subscription change once, and Peers follows it.
func TestHooksSubscribed(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{}
		a := getGossipsub(ctx, hosts[0])
		getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		time.Sleep(time.Second)
		A := hosts[0].ID()
		peers := func() []peer.ID {
			var ps []peer.ID
			h := hb.handle()
			onLoop(h, func() { ps = h.Peers("t") })
			return ps
		}
		subs := func() []recSub {
			hb.mu.Lock()
			defer hb.mu.Unlock()
			var out []recSub
			for _, s := range hb.subs {
				if s.topic == "t" {
					out = append(out, s)
				}
			}
			return out
		}

		tops, ss := subscribed(t, "t", a)
		time.Sleep(time.Second)
		if got := subs(); len(got) != 1 || got[0] != (recSub{A, "t", true}) {
			t.Fatalf("after A subscribed, Subscribed got %v, want (A, t, on) once", got)
		}
		if got := peers(); len(got) != 1 || got[0] != A {
			t.Fatalf("Peers(t) = %v, want [A]", got)
		}

		ss[0].Cancel()
		if err := tops[0].Close(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if got := subs(); len(got) != 2 || got[1] != (recSub{A, "t", false}) {
			t.Fatalf("after A left, Subscribed got %v, want (A, t, on) then (A, t, off)", got)
		}
		if got := peers(); len(got) != 0 {
			t.Fatalf("Peers(t) = %v, want none", got)
		}
	})
}

// Grafted and Pruned report each committed change of a topic's mesh once, and Mesh follows them.
func TestHooksMesh(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		hb := &recHooks{}
		a := getGossipsub(ctx, hosts[0])
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb))
		connect(t, hosts[0], hosts[1])
		tops, ss := subscribed(t, "t", a, b)
		time.Sleep(3 * time.Second)
		A := hosts[0].ID()
		changes := func() (grafts, prunes int) {
			hb.mu.Lock()
			defer hb.mu.Unlock()
			for _, c := range hb.mesh {
				switch {
				case c.p == A && c.topic == "t" && c.on:
					grafts++
				case c.p == A && c.topic == "t":
					prunes++
				}
			}
			return grafts, prunes
		}
		mesh := func() []peer.ID {
			var ps []peer.ID
			h := hb.handle()
			onLoop(h, func() { ps = h.Mesh("t") })
			return ps
		}
		if g, p := changes(); g != 1 || p != 0 {
			t.Fatalf("after both joined: %d grafts and %d prunes of A, want 1 and 0", g, p)
		}
		if got := mesh(); len(got) != 1 || got[0] != A {
			t.Fatalf("Mesh(t) = %v, want [A]", got)
		}

		ss[0].Cancel()
		if err := tops[0].Close(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		if g, p := changes(); g != 1 || p != 1 {
			t.Fatalf("after A left: %d grafts and %d prunes of A, want 1 and 1", g, p)
		}
		if got := mesh(); len(got) != 0 {
			t.Fatalf("Mesh(t) = %v, want none", got)
		}
	})
}

// The router marks each RPC it handled with EndAsks after its messages, offers and asks, and with
// EndRPC after its holdings.
func TestHooksEndRPC(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		ha := &recHooks{}
		hb := &recHooks{topics: map[string]bool{"t": true}, takes: []string{"WANT\x04", "HAVE\x01", "HAVE\x04"}}
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha), unsigned())
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb), unsigned())
		connect(t, hosts[0], hosts[1])
		subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)
		hb.mu.Lock()
		hb.log, hb.took = nil, false
		hb.mu.Unlock()

		topic := "t"
		msg := func(data string) []*pb.Message { return []*pb.Message{{Topic: &topic, Data: []byte(data)}} }
		rpcs := []*RPC{
			{RPC: pb.RPC{Publish: msg("x"), Control: &pb.ControlMessage{
				Ihave:     []*pb.ControlIHave{{TopicID: &topic, MessageIDs: []string{have1}}},
				Iwant:     []*pb.ControlIWant{{MessageIDs: []string{wantID}}},
				Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{haveID}}},
			}}},
			{RPC: pb.RPC{Publish: msg("y")}},
			{RPC: pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{wantID}}}}}},
		}
		for i, rpc := range rpcs {
			if !send(ha.handle(), hosts[1].ID(), rpc, nil) {
				t.Fatalf("A's queue to B refused RPC %d", i+1)
			}
			time.Sleep(time.Second)
		}

		hb.mu.Lock()
		got := strings.Join(hb.log, " ")
		hb.mu.Unlock()
		if want := "msg offers asks mid holdings end msg mid end asks mid end"; got != want {
			t.Fatalf("B's hooks logged %q, want %q", got, want)
		}
	})
}

// unsigned is the signing policy of a network whose messages carry no signature and no source, as
// Ethereum's: StrictNoSign with no author.
func unsigned() Option {
	return func(p *PubSub) error {
		if err := WithMessageSignaturePolicy(StrictNoSign)(p); err != nil {
			return err
		}
		return WithNoAuthor()(p)
	}
}

// rejectTracer records the reasons of the rejections the router traces, and its deliveries.
type rejectTracer struct {
	mockRawTracer
	mu        sync.Mutex
	reasons   []string
	delivered []string
}

func (r *rejectTracer) RejectMessage(msg *Message, reason string) {
	r.mu.Lock()
	r.reasons = append(r.reasons, string(msg.GetData())+":"+reason)
	r.mu.Unlock()
}

func (r *rejectTracer) DeliverMessage(msg *Message) {
	r.mu.Lock()
	r.delivered = append(r.delivered, string(msg.GetData()))
	r.mu.Unlock()
}

// A claimed topic's message passes gossipsub's checks before the seen cache on its way to the hooks:
// under StrictNoSign, one with a sequence number or a signature is refused and traced, and a clean
// one reaches the hooks.
func TestHooksClaimedVetted(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		ha := &recHooks{}
		hb := &recHooks{topics: map[string]bool{"t": true}}
		tr := &rejectTracer{}
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha), unsigned())
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb), unsigned(), WithRawTracer(tr))
		connect(t, hosts[0], hosts[1])
		subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)

		topic := "t"
		if !send(ha.handle(), hosts[1].ID(), &RPC{RPC: pb.RPC{Publish: []*pb.Message{
			{Topic: &topic, Data: []byte("seqno"), Seqno: []byte{1}},
			{Topic: &topic, Data: []byte("signed"), Signature: []byte{1}},
			{Topic: &topic, Data: []byte("clean")},
		}}}, nil) {
			t.Fatal("A's queue to B refused the RPC")
		}
		time.Sleep(time.Second)

		hb.mu.Lock()
		msgs := append([]recMsg(nil), hb.msgs...)
		hb.mu.Unlock()
		if len(msgs) != 1 || msgs[0] != (recMsg{hosts[0].ID(), "clean"}) {
			t.Fatalf("B's Message got %v, want the clean message from A once", msgs)
		}
		tr.mu.Lock()
		defer tr.mu.Unlock()
		want := []string{"seqno:" + RejectUnexpectedAuthInfo, "signed:" + RejectUnexpectedSignature}
		if strings.Join(tr.reasons, " ") != strings.Join(want, " ") {
			t.Fatalf("B traced the rejections %q, want %q", tr.reasons, want)
		}
	})
}

// Validated hands the hooks' verdict to the router's tracers and score: a reject is an invalid
// message of the sender's (P4), an accept a first delivery (P2), an ignore neither.
func TestHooksValidated(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		A := hosts[0].ID()
		ha := &recHooks{}
		hb := &recHooks{topics: map[string]bool{"t": true}}
		tr := &rejectTracer{}
		a := getGossipsub(ctx, hosts[0], WithRouterHooks(ha), unsigned())
		b := getGossipsub(ctx, hosts[1], WithRouterHooks(hb), unsigned(), WithRawTracer(tr), WithPeerScore(
			&PeerScoreParams{
				AppSpecificScore: func(peer.ID) float64 { return 0 },
				Topics: map[string]*TopicScoreParams{"t": {
					TopicWeight:                    1,
					TimeInMeshQuantum:              time.Second,
					FirstMessageDeliveriesWeight:   1,
					FirstMessageDeliveriesDecay:    0.5,
					FirstMessageDeliveriesCap:      10,
					InvalidMessageDeliveriesWeight: -1,
					InvalidMessageDeliveriesDecay:  0.5,
				}},
				DecayInterval: time.Hour,
				DecayToZero:   DefaultDecayToZero,
			},
			&PeerScoreThresholds{GossipThreshold: -10, PublishThreshold: -100, GraylistThreshold: -1000},
		))
		connect(t, hosts[0], hosts[1])
		subscribed(t, "t", a, b)
		time.Sleep(2 * time.Second)

		topic := "t"
		h := hb.handle()
		score := func(data string, v ValidationResult) float64 {
			var s float64
			onLoop(h, func() {
				h.Validated(A, &pb.Message{Topic: &topic, Data: []byte(data)}, v)
				s = h.Score(A)
			})
			return s
		}
		if s := score("bad", ValidationReject); s != -1 {
			t.Fatalf("A's score after a rejected message %v, want -1 (P4)", s)
		}
		if s := score("good", ValidationAccept); s != 0 {
			t.Fatalf("A's score after an accepted message %v, want 0 (P4 -1, P2 +1)", s)
		}
		if s := score("dull", ValidationIgnore); s != 0 {
			t.Fatalf("A's score after an ignored message %v, want 0", s)
		}
		tr.mu.Lock()
		defer tr.mu.Unlock()
		if got, want := strings.Join(tr.reasons, " "), "bad:"+RejectValidationFailed+" dull:"+RejectValidationIgnored; got != want {
			t.Fatalf("B traced the rejections %q, want %q", got, want)
		}
		if len(tr.delivered) != 1 || tr.delivered[0] != "good" {
			t.Fatalf("B traced the deliveries %q, want good", tr.delivered)
		}
	})
}
