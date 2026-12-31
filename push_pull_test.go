package pubsub

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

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

// The router pushes to a peer that would ignore another IHAVE.
func TestPushPullAtIHaveLimit(t *testing.T) {
	const limit = 3
	for name, test := range map[string]func(t *testing.T, n *ihaveLimitNode){
		"sent": func(t *testing.T, n *ihaveLimitNode) {
			for range limit {
				n.forward(nil, []int{3, 4, 5, 6})
			}
			n.forward([]int{3, 4, 5, 6}, nil)
			time.Sleep(time.Second)
			n.forward(nil, []int{3, 4, 5, 6})
			time.Sleep(2 * time.Second)
			withGSRouter(n.ps, func(gs *GossipSubRouter) {
				if n := len(gs.ihaves.rpcs); n != 0 {
					t.Errorf("expected the heartbeat to forget the old IHAVEs, got those to %d peers", n)
				}
			})
		},
		"queued": func(t *testing.T, n *ihaveLimitNode) {
			q := n.peers[3].stopSending(n.ps)
			for range limit {
				n.forward(nil, []int{4, 5, 6}) // and one IHAVE in the queue
			}
			time.Sleep(time.Second)
			msg := n.forward(nil, []int{4, 5, 6}) // only peer 3 is still at the limit
			q.queueMu.Lock()
			defer q.queueMu.Unlock()
			rpcs := q.queue.normal
			if last := rpcs[len(rpcs)-1]; len(last.GetPublish()) != 1 || string(last.GetPublish()[0].GetData()) != msg {
				t.Errorf("expected a push after %d IHAVEs in the queue, got %v", limit, last)
			}
		},
		// the peer's count goes on when it reconnects
		"reconnected": func(t *testing.T, n *ihaveLimitNode) {
			for range limit {
				n.forward(nil, []int{3, 4, 5, 6})
			}
			// the writer of the old stream hasn't reported its last RPC yet
			var late *RPC
			p := n.peers[3].ID()
			withGSRouter(n.ps, func(gs *GossipSubRouter) {
				gs.ihaves.Lock()
				defer gs.ihaves.Unlock()
				for rpc, sent := range gs.ihaves.rpcs[p] {
					if late == nil || sent.After(gs.ihaves.rpcs[p][late]) {
						late = rpc
					}
				}
				gs.ihaves.rpcs[p][late] = time.Time{}
			})
			n.reconnect(3)
			n.forward([]int{3, 4, 5, 6}, nil)
			withGSRouter(n.ps, func(gs *GossipSubRouter) { gs.ihaves.SendRPCCompleted(late, p, 0) })
			time.Sleep(time.Second)
			n.forward(nil, []int{3, 4, 5, 6})
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers := newPushPullNode(ctx, t)
				withGSRouter(ps, func(gs *GossipSubRouter) { gs.params.MaxIHaveMessages = limit })
				test(t, &ihaveLimitNode{t: t, ctx: ctx, ps: ps, peers: peers})
			})
		})
	}
}

type ihaveLimitNode struct {
	t     *testing.T
	ctx   context.Context
	ps    *PubSub
	peers []*fakePeer
	sent  int
}

// forward has peer 0 send a new message, which peers 1 and 2 don't want, so that no other peer has to get a
// push. It checks which of the others get a copy, and which an IHAVE.
func (n *ihaveLimitNode) forward(copies, ihaves []int) string {
	n.t.Helper()
	n.sent++
	msg := strings.Repeat("x", 5+n.sent)
	n.peers[1].dontWant(msg)
	n.peers[2].dontWant(msg)
	time.Sleep(5 * time.Millisecond)
	n.peers[0].push(msg)
	time.Sleep(5 * time.Millisecond)
	var gotCopies, gotIHaves []int
	for i, f := range n.peers {
		for range f.copies(msg) {
			gotCopies = append(gotCopies, i)
		}
		for range f.gossipAbout(msg) {
			gotIHaves = append(gotIHaves, i)
		}
	}
	if !slices.Equal(gotCopies, copies) || !slices.Equal(gotIHaves, ihaves) {
		n.t.Errorf("message %d: expected copies to %v and IHAVEs to %v, got them to %v and %v", n.sent, copies, ihaves, gotCopies, gotIHaves)
	}
	return msg
}

// reconnect closes the connection to a peer, and puts it back into the mesh when it is connected again.
func (n *ihaveLimitNode) reconnect(i int) {
	n.t.Helper()
	old := n.peers[i]
	connected := func() (ok bool) {
		withGSRouter(n.ps, func(gs *GossipSubRouter) { _, ok = gs.peers[old.ID()] })
		return ok
	}
	old.stop()
	if err := n.ps.host.Network().ClosePeer(old.ID()); err != nil {
		n.t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if connected() {
		n.t.Fatal("expected the peer to be gone")
	}
	n.peers[i] = newFakePeer(n.ctx, n.t, old.Host, "test")
	connect(n.t, n.ps.host, old.Host)
	time.Sleep(20 * time.Millisecond)
	if !connected() {
		n.t.Fatal("expected the peer to be back")
	}
	withGSRouter(n.ps, func(gs *GossipSubRouter) { gs.mesh["test"][old.ID()] = struct{}{} })
}

func TestIHaveCounter(t *testing.T) {
	const p = peer.ID("peer")
	open := map[peer.ID]protocol.ID{p: GossipSubID_v12}
	ihave := func() *RPC {
		return rpcWithControl(nil, []*pb.ControlIHave{{MessageIDs: []string{"id"}}}, nil, nil, nil, nil)
	}
	for name, test := range map[string]func(ic *ihaveCounter, expect func(int)){
		"other RPCs": func(ic *ihaveCounter, expect func(int)) {
			other := rpcWithMessages(&pb.Message{})
			ic.SendRPC(other, p)
			expect(0)
			ic.SendRPCCompleted(other, p, 0)
			expect(0)
		},
		"sent before SendRPC": func(ic *ihaveCounter, expect func(int)) {
			rpc := ihave()
			ic.SendRPCCompleted(rpc, p, 0)
			ic.SendRPC(rpc, p)
			expect(1)
			time.Sleep(1100 * time.Millisecond)
			expect(0)
		},
		// the late RPC counts already before SendRPCCompleted, and the one that wasn't sent for an interval
		"sent on a stream that has closed": func(ic *ihaveCounter, expect func(int)) {
			late := ihave()
			ic.SendRPC(late, p)
			ic.SendRPC(ihave(), p)
			ic.OnClosedOutboundStream(p)
			ic.OnNewOutboundStream(p, GossipSubID_v12)
			ic.SendRPC(ihave(), p) // waits in the new queue
			expect(3)
			ic.SendRPCCompleted(late, p, 0)
			expect(3)
			time.Sleep(1100 * time.Millisecond)
			expect(1)
		},
		"waits in the queue": func(ic *ihaveCounter, expect func(int)) {
			ic.SendRPC(ihave(), p)
			for range 3 {
				ic.expire(open)
				time.Sleep(1100 * time.Millisecond)
			}
			expect(1)
		},
		"stream never opened": func(ic *ihaveCounter, expect func(int)) {
			ic.SendRPC(ihave(), p)
			ic.expire(nil)
			expect(1)
			time.Sleep(1100 * time.Millisecond)
			ic.expire(nil)
			if n := len(ic.rpcs); n != 0 {
				t.Errorf("expected nothing about a peer without a stream, got %d peers", n)
			}
		},
		"forgets": func(ic *ihaveCounter, expect func(int)) {
			for range 50 {
				rpc := ihave()
				ic.SendRPC(rpc, p)
				ic.SendRPCCompleted(rpc, p, 0)
				time.Sleep(300 * time.Millisecond)
				ic.expire(open)
			}
			expect(3)
			if n := len(ic.rpcs[p]); n != 3 {
				t.Errorf("expected 3 stored RPCs, got %d", n)
			}
			time.Sleep(time.Second)
			ic.expire(open)
			if n := len(ic.rpcs); n != 0 {
				t.Errorf("expected nothing about a peer without recent IHAVEs, got %d peers", n)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ic := newIHaveCounter(time.Second)
				test(ic, func(expected int) {
					t.Helper()
					if n := ic.count(p); n != expected {
						t.Errorf("expected %d IHAVEs to count, got %d", expected, n)
					}
				})
			})
		})
	}
}
