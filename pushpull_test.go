package pubsub

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

func anyTopic(string) bool { return true }

// meshOf puts peers into topic and into its mesh, and returns what takes them out again.
func meshOf(gs *GossipSubRouter, topic string, peers []peer.ID) (undo func()) {
	gs.p.topics[topic] = make(map[peer.ID]peerTopicState)
	gs.mesh[topic] = make(map[peer.ID]struct{})
	for _, p := range peers {
		gs.p.topics[topic][p] = peerTopicState{}
		gs.mesh[topic][p] = struct{}{}
	}
	return func() { delete(gs.p.topics, topic); delete(gs.mesh, topic) }
}

// relayed is a message of topic that another node published, and that came from a third.
func relayed(gs *GossipSubRouter, topic, data string) *Message {
	m := ownMessage(gs, topic, data)
	m.From, m.ReceivedFrom = []byte("publisher"), "sender"
	return m
}

// TestPushPullSplit checks who gets a message and who gets an IHAVE for it: the pushes are r less the
// mesh peers that have said they hold the message, and every other mesh peer without it gets the IHAVE.
func TestPushPullSplit(t *testing.T) {
	peers := []peer.ID{"a", "b", "c", "d", "e", "f"}
	for name, c := range map[string]struct {
		r, holders     int
		own            bool
		topic          string
		pushes, offers int
	}{
		"a relay":                           {r: 2, topic: "t", pushes: 2, offers: 4},
		"one mesh peer holds it":            {r: 2, holders: 1, topic: "t", pushes: 1, offers: 4},
		"as many hold it as the pushes":     {r: 2, holders: 2, topic: "t", pushes: 0, offers: 4},
		"more hold it than the pushes":      {r: 2, holders: 4, topic: "t", pushes: 0, offers: 2},
		"no push":                           {r: 0, topic: "t", pushes: 0, offers: 6},
		"more pushes than mesh peers":       {r: 9, topic: "t", pushes: 6},
		"the publisher":                     {r: 2, own: true, topic: "t", pushes: 6},
		"the publisher, and two holders":    {r: 2, holders: 2, own: true, topic: "t", pushes: 4},
		"a topic that push-pull leaves out": {r: 2, topic: "other", pushes: 6},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				opts := []Option{WithPushPull(func(topic string) bool { return topic == "t" }, c.r)}
				ownGossipNode(t, opts, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					defer meshOf(gs, c.topic, peers)()
					m := relayed(gs, c.topic, "message")
					if c.own {
						m = ownMessage(gs, c.topic, "message")
					}
					for _, p := range peers[:c.holders] {
						gs.handleIDontWant(p, &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{gs.p.idGen.ID(m)}}}})
					}
					gs.Publish(m)
					pushes, offers := 0, 0
					for i, p := range peers {
						n, h := drain(t, q[p])
						if holds := i < c.holders; holds && n+h > 0 || n+h > 1 {
							t.Errorf("peer %s (holds the message: %v): %d messages and %d IHAVEs", p, holds, n, h)
						}
						pushes, offers = pushes+n, offers+h
					}
					if pushes != c.pushes || offers != c.offers {
						t.Errorf("%d pushes and %d IHAVEs, want %d and %d", pushes, offers, c.pushes, c.offers)
					}
				})
			})
		})
	}
}

// TestPushChoice checks who gets a push when the peers choose: b, d and f asked for pushes.
func TestPushChoice(t *testing.T) {
	peers := []peer.ID{"a", "b", "c", "d", "e", "f"}
	wants := func(p peer.ID) bool { return p == "b" || p == "d" || p == "f" }
	for name, c := range map[string]struct {
		all, others, own bool
		r                int
		holders          []peer.ID
		wanting, rest    int // the pushes to peers that asked for them, and to the others
		upTo             bool
	}{
		"all that ask, the others none":        {all: true, r: 2, wanting: 3},
		"all that ask, one of them has it":     {all: true, r: 2, holders: []peer.ID{"b"}, wanting: 2},
		"all that ask, others have it":         {all: true, r: 2, holders: []peer.ID{"a", "c"}, wanting: 3},
		"two of those that ask":                {r: 2, wanting: 2},
		"two less one that has it":             {r: 2, holders: []peer.ID{"a"}, wanting: 1},
		"more pushes than peers that ask":      {r: 5, wanting: 3},
		"all that ask, on top of two pushes":   {all: true, others: true, r: 2, wanting: 3, rest: 2, upTo: true},
		"all that ask, and no other push left": {all: true, others: true, r: 2, holders: []peer.ID{"a", "c"}, wanting: 3},
		"the publisher":                        {own: true, r: 2, wanting: 3, rest: 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				opts := []Option{WithPushPull(anyTopic, c.r), WithPushChoice(PushChoice{Wants: wants, All: c.all, Others: c.others})}
				ownGossipNode(t, opts, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					defer meshOf(gs, "t", peers)()
					m := relayed(gs, "t", "message")
					if c.own {
						m = ownMessage(gs, "t", "message")
					}
					mid := gs.p.idGen.ID(m)
					holds := make(map[peer.ID]bool)
					for _, p := range c.holders {
						holds[p] = true
						gs.handleIDontWant(p, &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{mid}}}})
					}
					// The peers that push-pull alone would push to, by their rank.
					first := make(map[peer.ID]bool)
					for range max(0, c.r-len(c.holders)) {
						var best peer.ID
						for _, p := range peers {
							if !holds[p] && !first[p] && (best == "" || pushRank(gs.p.host.ID(), mid, p) > pushRank(gs.p.host.ID(), mid, best)) {
								best = p
							}
						}
						first[best] = true
					}
					gs.Publish(m)
					wanting, rest := 0, 0
					for _, p := range peers {
						n, h := drain(t, q[p])
						if want := map[bool]int{false: 1}[holds[p]]; n+h != want {
							t.Errorf("peer %s (holds the message: %v): %d messages and %d IHAVEs", p, holds[p], n, h)
						}
						if wants(p) {
							wanting += n
						} else {
							rest += n
						}
						if c.others && !wants(p) && (n == 1) != first[p] {
							t.Errorf("peer %s: %d messages, and among push-pull's own pushes: %v", p, n, first[p])
						}
					}
					if wanting != c.wanting || rest > c.rest || !c.upTo && rest != c.rest {
						t.Errorf("%d pushes to the peers that ask and %d to the others, want %d and %d (at most: %v)", wanting, rest, c.wanting, c.rest, c.upTo)
					}
				})
			})
		})
	}
}

// TestPushPullScope checks that a relay pushes to the mesh peers that speak gossipsub v1.1 on top of its
// budget, and that a router outside the topic's mesh pushes to all its fanout peers.
func TestPushPullScope(t *testing.T) {
	peers := []peer.ID{"a", "b", "c", "d", "e", "f"}
	old := map[peer.ID]bool{"b": true, "e": true}
	const r = 1
	forward := func(t *testing.T, fanout bool) (pushed, offered map[peer.ID]int) {
		pushed, offered = make(map[peer.ID]int), make(map[peer.ID]int)
		ownGossipNode(t, []Option{WithPushPull(anyTopic, r)}, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
			defer meshOf(gs, "t", peers)()
			for p := range old {
				gs.peers[p] = GossipSubID_v11
			}
			if fanout {
				gs.fanout["t"] = gs.mesh["t"]
				delete(gs.mesh, "t")
				defer delete(gs.fanout, "t")
			}
			gs.Publish(relayed(gs, "t", "message"))
			for _, p := range peers {
				pushed[p], offered[p] = drain(t, q[p])
			}
		})
		return pushed, offered
	}
	t.Run("a mesh with v1.1 peers", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			pushed, offered := forward(t, false)
			budget := 0
			for _, p := range peers {
				if pushed[p]+offered[p] != 1 || old[p] && pushed[p] != 1 {
					t.Errorf("peer %s (v1.1: %v): %d messages and %d IHAVEs", p, old[p], pushed[p], offered[p])
				}
				if !old[p] {
					budget += pushed[p]
				}
			}
			if budget != r {
				t.Errorf("%d pushes to the peers that speak v1.2, want %d", budget, r)
			}
		})
	})
	t.Run("fanout", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			pushed, offered := forward(t, true)
			for _, p := range peers {
				if pushed[p] != 1 || offered[p] != 0 {
					t.Errorf("fanout peer %s: %d messages and %d IHAVEs, want the message", p, pushed[p], offered[p])
				}
			}
		})
	})
}

// TestPushPullRank checks that routers choose different peers for one message, that a router chooses
// different peers for different messages, and that neither the sender nor the publisher takes a place in
// the budget.
func TestPushPullRank(t *testing.T) {
	const rounds, r, copies = 40, 2, 8
	peers := make([]peer.ID, copies)
	for i := range peers {
		peers[i] = peer.ID(rune('a' + i))
	}
	round := func(t *testing.T, gs *GossipSubRouter, q map[peer.ID]*rpcQueue, data string, pushedTo map[peer.ID]int) {
		m := ownMessage(gs, "t", data)
		m.From, m.ReceivedFrom = []byte(peers[0]), peers[1]
		gs.Publish(m)
		pushes := 0
		for _, p := range peers {
			n, h := drain(t, q[p])
			if (p == peers[0] || p == peers[1]) && n+h > 0 {
				t.Errorf("%d messages and %d IHAVEs to the publisher or the sender", n, h)
			}
			pushedTo[p] += n
			pushes += n
		}
		if pushes != r {
			t.Errorf("%d pushes of %s, want %d", pushes, data, r)
		}
	}
	check := func(t *testing.T, pushedTo map[peer.ID]int) {
		for _, p := range peers[2:] {
			if pushedTo[p] == 0 {
				t.Errorf("no push to %s in %d rounds: %v", p, rounds, pushedTo)
			}
		}
	}
	t.Run("one message, many routers", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			pushedTo := make(map[peer.ID]int)
			for range rounds {
				ownGossipNode(t, []Option{WithPushPull(anyTopic, r)}, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					defer meshOf(gs, "t", peers)()
					round(t, gs, q, "message", pushedTo)
				})
			}
			check(t, pushedTo)
		})
	})
	t.Run("one router, many messages", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			pushedTo := make(map[peer.ID]int)
			ownGossipNode(t, []Option{WithPushPull(anyTopic, r)}, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
				defer meshOf(gs, "t", peers)()
				for i := range rounds {
					round(t, gs, q, fmt.Sprintf("message %d", i), pushedTo)
				}
			})
			check(t, pushedTo)
		})
	})
}

// TestAnnounceLimit checks that a peer that was sent as many IHAVEs within a heartbeat as it reads gets
// the message in place of one more, and that only RPCs with an IHAVE count, or every one with a control
// message under WithAnnounceLimitAnyControl.
func TestAnnounceLimit(t *testing.T) {
	const limit = 3
	control := func(kind string) *RPC {
		if kind == "IDONTWANT" {
			return rpcWithControl(nil, nil, nil, nil, nil, []*pb.ControlIDontWant{{MessageIDs: []string{"x"}}})
		}
		return rpcWithControl(nil, ihaveOf("t", "x").Ihave, nil, nil, nil, nil)
	}
	for name, c := range map[string]struct {
		kind   string
		sent   int // before the message is relayed
		wait   time.Duration
		any    bool // WithAnnounceLimitAnyControl
		pushes int
	}{
		"below the limit":         {kind: "IHAVE", sent: 2, pushes: 1},
		"at the limit":            {kind: "IHAVE", sent: 3, pushes: 2},
		"a heartbeat later":       {kind: "IHAVE", sent: 3, wait: time.Second, pushes: 1},
		"IDONTWANTs do not count": {kind: "IDONTWANT", sent: 9, pushes: 1},
		"IDONTWANTs count":        {kind: "IDONTWANT", sent: 3, any: true, pushes: 2},
		"too few IDONTWANTs":      {kind: "IDONTWANT", sent: 2, any: true, pushes: 1},
		"IHAVEs count, too":       {kind: "IHAVE", sent: 3, any: true, pushes: 2},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				peers := []peer.ID{"a", "b"}
				opts := []Option{WithPushPull(anyTopic, 1), WithAnnounceLimit(limit)}
				if c.any {
					opts = append(opts, WithAnnounceLimitAnyControl())
				}
				ownGossipNode(t, opts, peers, func(ps *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					defer meshOf(gs, "t", peers)()
					for _, p := range peers {
						for range c.sent {
							gs.sendRPC(p, control(c.kind), false)
						}
						drain(t, q[p])
					}
					time.Sleep(c.wait)
					gs.Publish(relayed(gs, "t", "message"))
					pushes, offers := 0, 0
					for _, p := range peers {
						n, h := drain(t, q[p])
						pushes, offers = pushes+n, offers+h
					}
					if pushes != c.pushes || pushes+offers != len(peers) {
						t.Errorf("%d pushes and %d IHAVEs, want %d pushes and the rest IHAVEs", pushes, offers, c.pushes)
					}
					if n, _ := ps.AnnounceLimitPushes(); n != int64(c.pushes-1) {
						t.Errorf("%d pushes counted in place of an IHAVE, want %d", n, c.pushes-1)
					}
					gs.OnClosedOutboundStream("a")
					if _, kept := gs.announceLimit.sent["a"]; kept {
						t.Error("the times of a peer that disconnected are kept")
					}
				})
			})
		})
	}
}

// TestPushPullOptions checks the options' preconditions.
func TestPushPullOptions(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ps := getGossipsub(t.Context(), getDefaultHosts(t, 1)[0])
		if err := WithAnnounceLimitAnyControl()(ps); err == nil {
			t.Error("accepted WithAnnounceLimitAnyControl without a limit")
		}
		if err := WithAnnounceLimit(10)(ps); err == nil {
			t.Error("an announcement limit accepted without push-pull")
		}
		if _, ok := ps.AnnounceLimitPushes(); ok {
			t.Error("counters without the option")
		}
		if err := WithPushChoice(PushChoice{Wants: func(peer.ID) bool { return true }})(ps); err == nil {
			t.Error("a choice of who gets pushes accepted without push-pull")
		}
		if err := WithPushPull(nil, 2)(ps); err == nil {
			t.Error("accepted without a topic function")
		}
		if err := WithPushPull(anyTopic, -1)(ps); err == nil {
			t.Error("accepted a negative number of pushes")
		}
		if err := WithPushPull(anyTopic, 2)(ps); err != nil {
			t.Fatal(err)
		}
		if err := WithPushChoice(PushChoice{All: true})(ps); err == nil {
			t.Error("a choice of who gets pushes accepted without the peers' wishes")
		}
		if err := WithAnnounceLimit(0)(ps); err == nil {
			t.Error("accepted an announcement limit of 0")
		}
	})
}

// TestPushPullDelivers publishes in a network that forwards by push-pull with all the request options on,
// and expects every message at every node, with less than half the copies that pushes alone bring.
func TestPushPullDelivers(t *testing.T) {
	copiesOf := func(t *testing.T, opts ...Option) (copies int64) {
		synctestTest(t, func(t *testing.T) {
			const n, msgs = 20, 10
			ctx := t.Context()
			hosts := getDefaultHosts(t, n)
			var received atomic.Int64
			count := &mockRawTracer{onRecvRPC: func(rpc *RPC) { received.Add(int64(len(rpc.GetPublish()))) }}
			var subs []*Subscription
			var psubs []*PubSub
			for i := range n {
				opts := append([]Option{WithFloodPublish(false), WithDeterministicRand(int64(i + 1)), WithRawTracer(count),
					WithIWantDiscipline(200 * time.Millisecond), WithOfferTable(nil), WithoutOfferIDBound(),
					WithIHaveCommitmentPark(1, 400*time.Millisecond, time.Millisecond, nil, nil),
					WithRequestRules(RequestRules{Quantile: 0.8, Floor: 200 * time.Millisecond, Ceiling: 3 * time.Second, ParkedOffers: true, RetryChecks: true, ReplaceFailed: true}),
					WithFailedPeersLast(RequestTrace{}),
					WithPacedGossip(GossipSubHeartbeatInterval/16, 0), WithPacedGossipPeers(),
					WithOwnGossipAfterPush(), WithOwnGossipWait(10, 1), WithIHaveOnlyLimit()}, opts...)
				ps := getGossipsub(ctx, hosts[i], opts...)
				sub, err := ps.Subscribe("t")
				if err != nil {
					t.Fatal(err)
				}
				psubs, subs = append(psubs, ps), append(subs, sub)
			}
			connectAll(t, hosts)
			time.Sleep(3 * time.Second)
			for m := range msgs {
				if err := psubs[m].Publish("t", []byte(fmt.Sprintf("message %d", m))); err != nil {
					t.Fatal(err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			for i, sub := range subs {
				for m := range msgs {
					ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
					if _, err := sub.Next(ctx); err != nil {
						t.Fatalf("node %d got %d of %d messages: %v", i, m, msgs, err)
					}
					cancel()
				}
			}
			copies = received.Load()
		})
		return copies
	}
	push := copiesOf(t)
	pushPull := copiesOf(t, WithPushPull(anyTopic, 2), WithAnnounceLimit(10))
	if pushPull*2 > push {
		t.Errorf("%d copies received with push-pull, %d with pushes alone; want less than half", pushPull, push)
	}
}
