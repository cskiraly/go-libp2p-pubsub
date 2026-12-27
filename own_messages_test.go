package pubsub

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

const testOwnGossipWait = 4

// newPublisher returns a router with a fake peer in its mesh, and one outside the mesh that gets its
// gossip. Nothing leaves the send queue to the peer in the mesh.
func newPublisher(ctx context.Context, t *testing.T) (ps *PubSub, inMesh, outside *fakePeer) {
	params := DefaultGossipSubParams()
	params.OwnGossipWait = testOwnGossipWait
	ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))
	inMesh, outside = peers[0], peers[1]
	withGSRouter(ps, func(gs *GossipSubRouter) {
		gs.mesh["test"] = map[peer.ID]struct{}{inMesh.ID(): {}}
		gs.backoff["test"] = map[peer.ID]time.Time{outside.ID(): time.Now().Add(time.Hour)}
		gs.p.peers[inMesh.ID()] = newRpcQueue(100)
	})
	return ps, inMesh, outside
}

// gossipAbout returns the number of times that the peer got an IHAVE for the message.
func (f *fakePeer) gossipAbout(mid string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, ihave := range rpc.GetControl().GetIhave() {
			for _, id := range ihave.GetMessageIDs() {
				if id == mid {
					n++
				}
			}
		}
	}
	return n
}

func TestOwnMessageWaitsForPushes(t *testing.T) {
	for name, tc := range map[string]struct {
		event func(t *testing.T, ps *PubSub, inMesh, outside *fakePeer) // one heartbeat after the publication
		ends  bool                                                      // whether it ends the wait
	}{
		"nothing": {event: func(*testing.T, *PubSub, *fakePeer, *fakePeer) {}},
		"push sent": {ends: true, event: func(t *testing.T, ps *PubSub, inMesh, _ *fakePeer) {
			withGSRouter(ps, func(gs *GossipSubRouter) {
				for gs.p.peers[inMesh.ID()].queue.Len() > 0 {
					rpc := gs.p.peers[inMesh.ID()].queue.Pop()
					gs.tracer.SendRPCCompleted(rpc, inMesh.ID(), 0)
				}
			})
		}},
		"answer sent": {event: func(t *testing.T, _ *PubSub, _, outside *fakePeer) {
			outside.send(&pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{"msg"}}}}})
			time.Sleep(20 * time.Millisecond)
			outside.mu.Lock()
			defer outside.mu.Unlock()
			if last := outside.received[len(outside.received)-1]; len(last.GetPublish()) != 1 {
				t.Error("expected the router to answer a request for the message")
			}
		}},
		"answer dropped": {event: func(_ *testing.T, ps *PubSub, inMesh, _ *fakePeer) {
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[inMesh.ID()].maxSize = 1 })
			inMesh.send(&pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{"msg"}}}}})
		}},
		"peer gone":         {ends: true, event: func(_ *testing.T, _ *PubSub, inMesh, _ *fakePeer) { inMesh.disconnect() }},
		"IHAVE from peer":   {ends: true, event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.announce("msg") }},
		"other IHAVE":       {event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.announce("another") }},
		"IDONTWANT of peer": {ends: true, event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.dontWant("msg") }},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, inMesh, outside := newPublisher(ctx, t)
				if err := ps.Publish("test", []byte("msg")); err != nil {
					t.Fatal(err)
				}

				time.Sleep(time.Second)
				if n := outside.gossipAbout("msg"); n != 0 {
					t.Fatalf("expected no gossip while the push waits, got %d IHAVEs", n)
				}
				tc.event(t, ps, inMesh, outside)
				time.Sleep(time.Second)

				expected, waited := 0, 1
				if tc.ends {
					expected = 1
				} else {
					waited = testOwnGossipWait
				}
				if n := outside.gossipAbout("msg"); n != expected {
					t.Errorf("expected %d IHAVEs after two heartbeats, got %d", expected, n)
				}

				// From then on the message has the usual time in the gossip and in the cache.
				inCache := func() (ok bool) {
					withGSRouter(ps, func(gs *GossipSubRouter) { _, ok = gs.mcache.Get("msg") })
					return ok
				}
				params := DefaultGossipSubParams()
				time.Sleep(time.Duration(waited-3+params.HistoryLength) * time.Second)
				if n := outside.gossipAbout("msg"); n != params.HistoryGossip {
					t.Errorf("expected %d IHAVEs in all, got %d", params.HistoryGossip, n)
				}
				if !inCache() {
					t.Error("expected the message to be still in the cache")
				}
				time.Sleep(time.Second)
				if inCache() {
					t.Error("expected the message to have left the cache")
				}
			})
		})
	}
}

// A push that doesn't fit into the send queue isn't waited for.
func TestOwnMessageWithDroppedPush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, inMesh, outside := newPublisher(ctx, t)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[inMesh.ID()] = newRpcQueue(0) })
		if err := ps.Publish("test", []byte("msg")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := outside.gossipAbout("msg"); n != 1 {
			t.Errorf("expected 1 IHAVE, got %d", n)
		}
	})
}

// The messages of others are in the gossip of the next heartbeat, even while they are being forwarded.
func TestOthersMessagesDontWait(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, outside := newPublisher(ctx, t)
		outside.push("msg")
		time.Sleep(time.Second)
		if n := outside.gossipAbout("msg"); n != 1 {
			t.Errorf("expected 1 IHAVE, got %d", n)
		}
	})
}
