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
func newPushPullNode(ctx context.Context, t *testing.T) (*PubSub, []*fakePeer) {
	params := GossipSubPlusParams()
	params.PushPull = func(topic string, size int) bool { return topic == "test" && size >= 5 }
	params.PushPullPeers = 2
	params.IDontWantMessageThreshold = 5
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
	params := GossipSubPlusParams()
	params.PushPull = func(string, int) bool { return true }
	params.PushPullPeers = 2
	if err := params.validate(); err != nil {
		t.Error(err)
	}
	params.IWantWindow = 0
	if err := params.validate(); err == nil {
		t.Error("expected push-pull without a request window to be refused")
	}
}
