package pubsub

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// TestPacedGossipQueuesAndReleases: under WithPacedGossip the heartbeat's IHAVEs wait in the
// pacer's queue, and each tick sends one: the first job that still has ids to offer, after
// dropping the stale jobs, those to a peer gone, and the ids the peer said it holds.
func TestPacedGossipQueuesAndReleases(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "pg", WithPacedGossip(time.Hour, 0)) // the ticker never fires here
		p1, p2, gone := peer.ID("p1"), peer.ID("p2"), peer.ID("gone")
		onLoopOf(t, ps, func() {
			gs.peers[p1], gs.peers[p2] = GossipSubID_v12, GossipSubID_v12
			gs.gossipTo(p1, "pg", []string{"a"})
			if len(gs.gossip) != 0 || len(gs.paced.queue) != 1 {
				t.Fatalf("a paced IHAVE went to the heartbeat's flush: gossip %v, queue %d", gs.gossip, len(gs.paced.queue))
			}
		})
		time.Sleep(GossipSubHeartbeatInterval) // the first job is now stale
		onLoopOf(t, ps, func() {
			gs.unwanted[p2] = map[checksum]int{computeChecksum("b"): 1} // set after the heartbeat that would age it
			gs.gossipTo(gone, "pg", []string{"a"})
			gs.gossipTo(p2, "pg", []string{"b"}) // p2 holds b: nothing to offer
			gs.gossipTo(p2, "pg", []string{"a", "b", "c"})
			gs.gossipTo(p1, "pg", []string{"d"})
			j, mids, ok := gs.nextPaced(time.Now())
			if !ok || j.p != p2 || fmt.Sprint(mids) != "[a c]" {
				t.Fatalf("released %v %v %v, want p2's a and c", ok, j.p, mids)
			}
			st, _ := ps.PacedGossipStats()
			if st.Dropped != 2 || st.Emptied != 1 || len(gs.paced.queue) != 1 {
				t.Fatalf("stats %+v, queue %d; want 2 dropped, 1 emptied, 1 left", st, len(gs.paced.queue))
			}
			gs.releaseGossip()
			if st, _ := ps.PacedGossipStats(); st.Released != 1 || len(gs.paced.queue) != 0 {
				t.Fatalf("after a release: stats %+v, queue %d", st, len(gs.paced.queue))
			}
		})
	})
}

// TestPacedGossipMinAge: a job whose ids are all younger than minAge goes to the back of the queue
// and ends the tick.
func TestPacedGossipMinAge(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "pg", WithPacedGossip(time.Hour, 100*time.Millisecond))
		p1 := peer.ID("p1")
		onLoopOf(t, ps, func() {
			gs.peers[p1] = GossipSubID_v12
			gs.pacedBorn("young")
			gs.gossipTo(p1, "pg", []string{"young"})
			gs.gossipTo(p1, "pg", []string{"other"})
			if _, _, ok := gs.nextPaced(time.Now()); ok {
				t.Fatal("released a job of young ids")
			}
			if st, _ := ps.PacedGossipStats(); st.Deferred != 1 || len(gs.paced.queue) != 2 || gs.paced.queue[1].mids[0] != "young" {
				t.Fatalf("stats %+v, queue %v; want the young job deferred to the back", st, gs.paced.queue)
			}
		})
		time.Sleep(100 * time.Millisecond)
		onLoopOf(t, ps, func() {
			if _, mids, ok := gs.nextPaced(time.Now()); !ok || mids[0] != "other" {
				t.Fatalf("released %v %v, want other", ok, mids)
			}
			if _, mids, ok := gs.nextPaced(time.Now()); !ok || mids[0] != "young" {
				t.Fatalf("released %v %v, want young, now old enough", ok, mids)
			}
		})
	})
}

// TestPacedGossipOff: without WithPacedGossip the heartbeat's IHAVEs go to its flush, as before.
func TestPacedGossipOff(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, gs := disciplinedNode(t, ctx, "pg")
		onLoopOf(t, ps, func() {
			gs.gossipTo(peer.ID("p1"), "pg", []string{"a"})
			if len(gs.gossip[peer.ID("p1")]) != 1 {
				t.Fatalf("gossip %v, want the IHAVE queued for the flush", gs.gossip)
			}
		})
		if _, ok := ps.PacedGossipStats(); ok {
			t.Fatal("paced-gossip stats without paced gossip")
		}
	})
}

// TestPacedGossipShufflesTopics: under WithDeterministicRand the heartbeat walks its topics sorted,
// and with WithPacedGossip emitShuffled queues their IHAVEs in a shuffle from the router's source,
// so the topic at the head of the pacer's queue changes from heartbeat to heartbeat, as gossipsub's
// map order makes it. Two routers with the same seed shuffle alike.
func TestPacedGossipShufflesTopics(t *testing.T) {
	topics := []string{"t0", "t1", "t2", "t3", "t4", "t5"}
	heads := func(seed int64) []string {
		var out []string
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, gs := disciplinedNode(t, ctx, "pg", WithDeterministicRand(seed), WithPacedGossip(time.Hour, 0))
			p1 := peer.ID("p1")
			onLoopOf(t, ps, func() {
				gs.peers[p1] = GossipSubID_v12
				for _, tp := range topics {
					gs.p.topics[tp] = map[peer.ID]peerTopicState{p1: {}}
					gs.mcache.Put(&Message{Message: &pb.Message{Topic: &tp}, ID: "m-" + tp})
				}
				for range 20 {
					held := make([]pacedEmission, 0, len(topics))
					for _, tp := range topics {
						held = append(held, pacedEmission{tp, nil})
					}
					gs.paced.queue = gs.paced.queue[:0]
					gs.emitShuffled(held)
					if len(gs.paced.queue) != len(topics) {
						t.Fatalf("queued %d jobs, want one a topic", len(gs.paced.queue))
					}
					out = append(out, gs.paced.queue[0].topic)
				}
			})
		})
		return out
	}
	a, b := heads(7), heads(7)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("one seed shuffled two ways: %v and %v", a, b)
	}
	seen := map[string]bool{}
	for _, h := range a {
		seen[h] = true
	}
	if len(seen) < 3 {
		t.Fatalf("heads %v: the same topics stay first", a)
	}
}

// TestPacedGossipByPeer checks how the heartbeat's gossip is spread by peer: one bundle a peer with
// every topic, as many peers at each tick as at any other, and no id that the peer holds.
func TestPacedGossipByPeer(t *testing.T) {
	hb := 1600 * time.Millisecond // 16 ticks of 100 ms
	t0 := time.Unix(1000, 0)
	const topics = 3
	newGS := func(peers int) *GossipSubRouter {
		gs := &GossipSubRouter{
			params:   GossipSubParams{HeartbeatInterval: hb},
			peers:    make(map[peer.ID]protocol.ID),
			unwanted: make(map[peer.ID]map[checksum]int),
			paced:    &pacedGossip{tick: hb / 16, byPeer: true, born: make(map[string]time.Time)},
		}
		// Topic by topic, as the heartbeat hands them over.
		for k := range topics {
			for i := range peers {
				p := peer.ID(fmt.Sprintf("p%d", i))
				gs.peers[p] = GossipSubID_v11
				gs.paced.queue = append(gs.paced.queue, pacedJob{p: p, topic: fmt.Sprintf("t%d", k), mids: []string{"x", "y"}, at: t0})
			}
		}
		gs.bundleGossip(t0)
		return gs
	}
	perTick := func(gs *GossipSubRouter) []int {
		n := make([]int, 16)
		seen := make(map[peer.ID]bool)
		for _, b := range gs.paced.bundles {
			if seen[b.p] || len(b.jobs) != topics {
				t.Fatalf("peer %s: seen before %v, %d topics; want one bundle with every topic", b.p, seen[b.p], len(b.jobs))
			}
			seen[b.p] = true
			n[b.due.Sub(t0)/(hb/16)]++
		}
		return n
	}
	t.Run("every peer gets one bundle, spread evenly over the ticks, none dropped", func(t *testing.T) {
		for _, peers := range []int{5, 16, 40, 92} {
			gs := newGS(peers)
			lo, hi := peers, 0
			for _, n := range perTick(gs) {
				lo, hi = min(lo, n), max(hi, n)
			}
			if len(gs.paced.bundles) != peers || hi-lo > 1 || gs.paced.dropped.Load() != 0 || len(gs.paced.queue) != 0 {
				t.Fatalf("%d peers: %d bundles, %d to %d a tick, %d dropped, %d still queued", peers, len(gs.paced.bundles), lo, hi, gs.paced.dropped.Load(), len(gs.paced.queue))
			}
		}
	})
	t.Run("a bundle's IHAVEs leave out what the peer holds", func(t *testing.T) {
		gs := newGS(1)
		gs.unwanted["p0"] = map[checksum]int{computeChecksum("x"): 3}
		ihave := gs.bundleIHaves(gs.paced.bundles[0])
		if len(ihave) != topics || gs.paced.released.Load() != topics || gs.paced.releasedIDs.Load() != topics {
			t.Fatalf("%d IHAVEs, %d released with %d ids, want %d each", len(ihave), gs.paced.released.Load(), gs.paced.releasedIDs.Load(), topics)
		}
		for _, h := range ihave {
			if len(h.MessageIDs) != 1 || h.MessageIDs[0] != "y" {
				t.Fatalf("topic %s offers %v, want y alone", h.GetTopicID(), h.MessageIDs)
			}
		}
		gs.unwanted["p0"][computeChecksum("y")] = 3
		if ihave := gs.bundleIHaves(gs.paced.bundles[0]); len(ihave) != 0 || gs.paced.emptied.Load() != topics {
			t.Fatal("nothing left to offer must leave no IHAVE")
		}
	})
}

// TestPacedGossipByPeerDelivers checks that every message published to a topic reaches a peer outside
// the mesh through gossip paced by peer: two hosts and no mesh (D = 0), so only IHAVE and IWANT can
// carry it.
func TestPacedGossipByPeerDelivers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx := t.Context()
		params := DefaultGossipSubParams()
		params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0
		hosts := getDefaultHosts(t, 2)
		tick := params.HeartbeatInterval / 16
		mk := func(i int) *PubSub {
			return getGossipsub(ctx, hosts[i], WithGossipSubParams(params), WithFloodPublish(false), WithPacedGossip(tick, 0), WithPacedGossipPeers())
		}
		a, b := mk(0), mk(1)
		connect(t, hosts[0], hosts[1])
		const topics = 3
		var subs []*Subscription
		for k := range topics {
			if _, err := a.Subscribe(fmt.Sprintf("t%d", k)); err != nil {
				t.Fatal(err)
			}
			s, err := b.Subscribe(fmt.Sprintf("t%d", k))
			if err != nil {
				t.Fatal(err)
			}
			subs = append(subs, s)
		}
		time.Sleep(2 * time.Second)
		for k := range topics {
			if err := a.Publish(fmt.Sprintf("t%d", k), []byte{byte(k)}); err != nil {
				t.Fatal(err)
			}
		}
		for k, s := range subs {
			if m, err := s.Next(ctx); err != nil || m.Data[0] != byte(k) {
				t.Fatalf("topic %d: %v %v", k, m, err)
			}
		}
		// Topics whose messages fall in one heartbeat share an RPC, so there are fewer RPCs than IHAVEs.
		if st, ok := a.PacedGossipStats(); !ok || st.Dropped != 0 || st.Released < topics || st.RPCs == 0 || st.RPCs >= st.Released {
			t.Fatalf("stats %+v", st)
		}
	})
}

// TestPacedGossipPeersOption checks the option's preconditions.
func TestPacedGossipPeersOption(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ps := getGossipsub(t.Context(), getDefaultHosts(t, 1)[0])
		if err := WithPacedGossipPeers()(ps); err == nil {
			t.Error("accepted without WithPacedGossip")
		}
		if err := WithPacedGossip(time.Hour, time.Millisecond)(ps); err != nil {
			t.Fatal(err)
		}
		if err := WithPacedGossipPeers()(ps); err == nil {
			t.Error("accepted with a minimum age")
		}
	})
}

// TestGossipsubPlusDelivers runs a sparse network with the discipline, the offer table and its bound,
// the park at k = 1 and paced gossip, and with none of them, and expects every message at every node
// in both. With small meshes most nodes get each message by gossip, so
// the asks, the retries and the pacer all run.
func TestGossipsubPlusDelivers(t *testing.T) {
	for _, plus := range []bool{false, true} {
		t.Run(fmt.Sprintf("plus=%v", plus), func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				const n, msgs = 20, 10
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := DefaultGossipSubParams()
				params.D, params.Dlo, params.Dhi, params.Dscore, params.Dout, params.Dlazy = 2, 1, 3, 1, 0, 4
				params.HeartbeatInterval = 700 * time.Millisecond
				var breaks, parks, retries atomic.Int64
				hosts := getDefaultHosts(t, n)
				psubs := getGossipsubsOptFn(ctx, hosts, func(i int, _ host.Host) []Option {
					opts := []Option{WithGossipSubParams(params), WithDeterministicRand(int64(i + 1))}
					if plus {
						opts = append(opts, WithIWantDiscipline(200*time.Millisecond), WithOfferTable(&retries), WithOfferPeerBound(64),
							WithIHaveCommitmentPark(1, 400*time.Millisecond, 30*time.Second, &breaks, &parks),
							WithPacedGossip(params.HeartbeatInterval/16, 0))
					}
					return opts
				})
				for i := range hosts {
					for _, d := range []int{1, 2, 3, 5, 8} {
						connect(t, hosts[i], hosts[(i+d)%n])
					}
				}
				subs := make([]*Subscription, n)
				for i, ps := range psubs {
					sub, err := ps.Subscribe("plus")
					if err != nil {
						t.Fatal(err)
					}
					subs[i] = sub
				}
				time.Sleep(3 * time.Second)
				for m := range msgs {
					if err := psubs[m%n].Publish("plus", []byte(fmt.Sprintf("message %d", m))); err != nil {
						t.Fatal(err)
					}
					time.Sleep(50 * time.Millisecond)
				}
				for i, sub := range subs {
					for m := range msgs {
						ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
						if _, err := sub.Next(ctx); err != nil {
							cancel()
							t.Fatalf("node %d got %d of %d messages", i, m, msgs)
						}
						cancel()
					}
				}
				var released int64
				for _, ps := range psubs {
					if st, ok := ps.PacedGossipStats(); ok {
						released += st.Released
					}
				}
				t.Logf("plus=%v: %d paced IHAVEs, %d retries, %d breaks, %d parks", plus, released, retries.Load(), breaks.Load(), parks.Load())
				if plus && released == 0 {
					t.Fatal("no paced IHAVE left")
				}
			})
		})
	}
}
