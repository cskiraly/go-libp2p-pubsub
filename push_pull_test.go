package pubsub

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// newPushPullNode returns a router that uses push-pull for messages of at least 5 bytes, and seven fake
// peers that are all in its mesh.
func newPushPullNode(ctx context.Context, t *testing.T, change ...func(*GossipSubParams)) (*PubSub, []*fakePeer) {
	params := GossipSubPushPullParams(func(topic string, size int) bool { return topic == "test" && size >= 5 })
	params.IDontWantMessageThreshold = 5
	params.MaxIHaveMessages = 100
	for _, f := range change {
		f(&params)
	}
	ps, peers := newNodeWithFakePeers(ctx, t, 7, WithGossipSubParams(params))
	withGSRouter(ps, func(gs *GossipSubRouter) {
		for _, f := range peers {
			gs.mesh["test"][f.ID()] = struct{}{}
		}
	})
	return ps, peers
}

// copies returns the number of copies of the message that the peer got.
func (f *fakePeer) copies(data string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, msg := range rpc.GetPublish() {
			if string(msg.GetData()) == data {
				n++
			}
		}
	}
	return n
}

func TestPushPull(t *testing.T) {
	type nodes []int // peers, by their index
	const msg = "large"
	for name, tc := range map[string]struct {
		msg      string
		before   func(gs *GossipSubRouter, peers []*fakePeer)
		own      bool  // whether the router publishes the message, or gets it from peer 0
		pushed   int   // number of peers that get a copy
		announce int   // number of peers that get an IHAVE
		copyTo   nodes // peers that must get a copy
		nothing  nodes // peers that must get neither
	}{
		"nobody has it": {msg: msg, pushed: 2, announce: 4, nothing: nodes{0}},
		"one peer has it": {msg: msg, pushed: 1, announce: 4, nothing: nodes{0, 1}, before: func(_ *GossipSubRouter, peers []*fakePeer) {
			peers[1].dontWant(msg)
		}},
		"three peers have it": {msg: msg, pushed: 0, announce: 3, nothing: nodes{0, 1, 2, 3}, before: func(_ *GossipSubRouter, peers []*fakePeer) {
			peers[1].dontWant(msg)
			peers[2].dontWant(msg)
			peers[3].dontWant(msg)
		}},
		"sender has sent an IDONTWANT": {msg: msg, pushed: 1, announce: 5, nothing: nodes{0}, before: func(_ *GossipSubRouter, peers []*fakePeer) {
			peers[0].dontWant(msg)
		}},
		"peer outside the mesh has it": {msg: msg, pushed: 2, announce: 3, nothing: nodes{0, 1}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			delete(gs.mesh["test"], peers[1].ID())
			peers[1].dontWant(msg)
		}},
		"two peers without IDONTWANT": {msg: msg, pushed: 4, announce: 2, copyTo: nodes{1, 2}, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			gs.peers[peers[1].ID()] = GossipSubID_v11
			gs.peers[peers[2].ID()] = GossipSubID_v11
		}},
		"direct peer": {msg: msg, pushed: 3, announce: 3, copyTo: nodes{1}, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			gs.direct = map[peer.ID]struct{}{peers[1].ID(): {}}
			delete(gs.mesh["test"], peers[1].ID())
		}},
		"direct peer in the mesh": {msg: msg, pushed: 3, announce: 3, copyTo: nodes{1}, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			gs.direct = map[peer.ID]struct{}{peers[1].ID(): {}}
		}},
		"small mesh": {msg: msg, pushed: 1, announce: 0, copyTo: nodes{1}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			gs.mesh["test"] = map[peer.ID]struct{}{peers[1].ID(): {}}
		}},
		"message not chosen": {msg: "tiny", pushed: 6, nothing: nodes{0}, before: func(gs *GossipSubRouter, _ []*fakePeer) {
			gs.params.IDontWantMessageThreshold = 1
		}},
		"no IDONTWANT for the message": {msg: msg, pushed: 6, nothing: nodes{0}, before: func(gs *GossipSubRouter, _ []*fakePeer) {
			gs.params.IDontWantMessageThreshold = len(msg) + 1
		}},
		"own message": {msg: msg, own: true, pushed: 7},
		"nobody takes announcements": {msg: msg, pushed: 6, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			takeAnnouncements(gs)
		}},
		"all but one take announcements": {msg: msg, pushed: 2, announce: 4, copyTo: nodes{1}, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			takeAnnouncements(gs, peers[2:]...)
		}},
		"one takes announcements": {msg: msg, pushed: 5, announce: 1, copyTo: nodes{2, 3, 4, 5, 6}, nothing: nodes{0}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			takeAnnouncements(gs, peers[1])
		}},
		"one takes announcements and the others have it": {msg: msg, pushed: 0, announce: 1, nothing: nodes{0, 2, 3, 4, 5, 6}, before: func(gs *GossipSubRouter, peers []*fakePeer) {
			takeAnnouncements(gs, peers[1])
			for _, f := range peers[2:] {
				f.dontWant(msg)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers := newPushPullNode(ctx, t)
				if tc.before != nil {
					withGSRouter(ps, func(gs *GossipSubRouter) { tc.before(gs, peers) })
					time.Sleep(20 * time.Millisecond)
				}
				if tc.own {
					if err := ps.Publish("test", []byte(tc.msg)); err != nil {
						t.Fatal(err)
					}
				} else {
					peers[0].push(tc.msg)
				}
				time.Sleep(20 * time.Millisecond)

				var pushed, announced int
				for i, f := range peers {
					n, m := f.copies(tc.msg), f.gossipAbout(tc.msg)
					if n+m > 1 || slices.Contains(tc.nothing, i) && n+m > 0 || slices.Contains(tc.copyTo, i) && n != 1 {
						t.Errorf("peer %d got %d copies and %d IHAVEs", i, n, m)
					}
					pushed += n
					announced += m
				}
				if pushed != tc.pushed || announced != tc.announce {
					t.Errorf("expected %d copies and %d IHAVEs, got %d and %d", tc.pushed, tc.announce, pushed, announced)
				}
			})
		})
	}
}

// takeAnnouncements limits push-pull to the peers that say that they take announcements, which are these.
func takeAnnouncements(gs *GossipSubRouter, peers ...*fakePeer) {
	gs.params.PushPullByExtension = true
	for _, f := range peers {
		gs.extensions.peerExtensions[f.ID()] = PeerExtensions{PushPull: true}
	}
}

func TestPushPullExtension(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 3)
		time.Sleep(time.Millisecond) // identify starts to listen for new protocols
		plus := GossipSubPlusParams()
		plus.MaxIHaveMessages = PushPullIHaves
		takes := plus
		takes.TakeAnnouncements = true
		router := getGossipsub(ctx, hosts[0], WithGossipSubParams(plus))
		for i, params := range map[int]GossipSubParams{1: plus, 2: takes} {
			if _, err := getGossipsub(ctx, hosts[i], WithGossipSubParams(params)).Subscribe("test"); err != nil {
				t.Fatal(err)
			}
		}
		connect(t, hosts[0], hosts[1])
		connect(t, hosts[0], hosts[2])
		time.Sleep(time.Second)
		withGSRouter(router, func(gs *GossipSubRouter) {
			for i, want := range map[int]bool{1: false, 2: true} {
				if ext, ok := gs.extensions.peerExtensions[hosts[i].ID()]; !ok || ext.PushPull != want {
					t.Errorf("node %d: takes announcements: %t (known: %t), want %t", i, ext.PushPull, ok, want)
				}
			}
		})
	})
}

func TestTakeAnnouncementsNeedsLimits(t *testing.T) {
	params := GossipSubPlusParams()
	params.TakeAnnouncements = true
	if err := params.validate(); err == nil {
		t.Error("expected an error for the default MaxIHaveMessages")
	}
	params.MaxIHaveMessages = PushPullIHaves
	if err := params.validate(); err != nil {
		t.Error(err)
	}
	params.IWantWindow = 0
	if err := params.validate(); err == nil {
		t.Error("expected an error without an IWantWindow")
	}
	params = GossipSubPlusParams()
	params.PushPullByExtension = true
	if err := params.validate(); err == nil {
		t.Error("expected an error for PushPullByExtension without PushPull")
	}
}

func TestPushPullAnswersRequests(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newPushPullNode(ctx, t)
		peers[0].push("large")
		time.Sleep(20 * time.Millisecond)
		for _, f := range peers {
			if f.gossipAbout("large") > 0 {
				f.send(&pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{"large"}}}}})
			}
		}
		time.Sleep(20 * time.Millisecond)
		for i, f := range peers[1:] {
			if n := f.copies("large"); n != 1 {
				t.Errorf("expected peer %d to have one copy, got %d", i+1, n)
			}
		}
	})
}

// An IHAVE that doesn't fit into the send queue of one peer still gets to the others.
func TestPushPullWithFullQueues(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newPushPullNode(ctx, t)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			for _, f := range peers[1:4] {
				gs.p.peers[f.ID()] = newRpcQueue(0)
			}
		})
		for i := range 5 {
			msg := strings.Repeat("x", 5+i)
			peers[0].push(msg)
			time.Sleep(20 * time.Millisecond)
			for j, f := range peers[4:] {
				if f.copies(msg)+f.gossipAbout(msg) != 1 {
					t.Errorf("expected peer %d to get a copy or an IHAVE", j+4)
				}
			}
		}
	})
}

func TestPushPullChoosesPeersAtRandom(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newPushPullNode(ctx, t)
		const messages = 60
		for i := range messages {
			peers[0].push(strings.Repeat("x", 5+i))
			time.Sleep(20 * time.Millisecond) // so that no queue gets full
		}
		total := 0
		for i, f := range peers[1:] {
			pushed := 0
			for j := range messages {
				pushed += f.copies(strings.Repeat("x", 5+j))
			}
			// 20 on average, with a standard deviation of 3.7
			if pushed < 2 || pushed > 38 {
				t.Errorf("expected a third of the %d messages to be pushed to peer %d, got %d", messages, i+1, pushed)
			}
			total += pushed
		}
		if total != 2*messages {
			t.Errorf("expected 2 pushes for each of the %d messages, got %d", messages, total)
		}
	})
}

func TestPushPullNeedsRequestWindow(t *testing.T) {
	params := GossipSubPushPullParams(func(string, int) bool { return true })
	if err := params.validate(); err != nil {
		t.Error(err)
	}
	params.IWantWindow = 0
	if err := params.validate(); err == nil {
		t.Error("expected push-pull without a request window to be refused")
	}
}

// A router pushes to a peer that would ignore another IHAVE.
func TestPushPullAtIHaveLimit(t *testing.T) {
	const limit = 3
	forEachMessage := func(ps *PubSub, peers []*fakePeer, first, n int, check func(msg string, i int)) {
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.params.MaxIHaveMessages = limit })
		for i := range n {
			msg := strings.Repeat("x", first+i)
			peers[1].dontWant(msg)
			peers[2].dontWant(msg) // so that the router pushes to no other peer
			time.Sleep(5 * time.Millisecond)
			peers[0].push(msg)
			time.Sleep(5 * time.Millisecond)
			check(msg, i)
		}
	}

	t.Run("sent", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, peers := newPushPullNode(ctx, t)
			expectIHave := func(expected func(i int) bool) func(string, int) {
				return func(msg string, i int) {
					for j, f := range peers[3:] {
						if ihave := f.gossipAbout(msg) == 1; ihave != expected(i) || ihave == (f.copies(msg) == 1) {
							t.Errorf("message %d, peer %d: got an IHAVE: %v, expected %v; %d copies", i, j+3, ihave, expected(i), f.copies(msg))
						}
					}
				}
			}
			forEachMessage(ps, peers, 5, limit+2, expectIHave(func(i int) bool { return i < limit }))
			time.Sleep(time.Second)
			forEachMessage(ps, peers, 50, 1, expectIHave(func(int) bool { return true }))
		})
	})

	t.Run("queued", func(t *testing.T) {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, peers := newPushPullNode(ctx, t)
			queue := newRpcQueue(100) // nothing leaves it
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[3].ID()] = queue })
			forEachMessage(ps, peers, 5, limit, func(string, int) {})
			time.Sleep(time.Second)
			forEachMessage(ps, peers, 50, 1, func(msg string, _ int) {
				withGSRouter(ps, func(*GossipSubRouter) {
					var last *RPC
					for queue.queue.Len() > 0 {
						last = queue.queue.Pop()
					}
					if len(last.GetPublish()) != 1 || string(last.GetPublish()[0].GetData()) != msg {
						t.Errorf("expected a push while %d IHAVEs wait in the queue, got %v", limit, last)
					}
				})
			})
		})
	})
}

// The router remembers the IHAVEs of one heartbeat interval only, also for a peer that it doesn't push to.
func TestIHaveCounterForgets(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ic := newIHaveCounter(time.Second)
		p := peer.ID("peer")
		ic.OnNewOutboundStream(p, GossipSubID_v12)
		ihave := rpcWithControl(nil, []*pb.ControlIHave{{MessageIDs: []string{"id"}}}, nil, nil, nil, nil)
		for range 50 {
			ic.SendRPC(ihave, p)
			ic.SendRPCCompleted(ihave, p, 0)
			time.Sleep(300 * time.Millisecond)
		}
		if n := len(ic.peers[p].sent); n != 4 {
			t.Errorf("expected the 4 IHAVEs of the last interval, got %d", n)
		}
		if n := ic.count(p); n != 3 {
			t.Errorf("expected 3 IHAVEs to count, got %d", n)
		}
		ic.OnClosedOutboundStream(p)
		if n := len(ic.peers); n != 0 {
			t.Errorf("expected nothing about a peer that is gone, got %d peers", n)
		}
	})
}
