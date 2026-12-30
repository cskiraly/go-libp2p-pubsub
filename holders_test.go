package pubsub

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func (f *fakePeer) request(mid string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: []string{mid}}}}})
}

// holdBack lets the node ignore all messages until it returns true.
func holdBack(t *testing.T, ps *PubSub) *atomic.Bool {
	t.Helper()
	var ready atomic.Bool
	if err := ps.RegisterTopicValidator("test", func(_ context.Context, p peer.ID, _ *Message) ValidationResult {
		if ready.Load() {
			return ValidationAccept
		}
		return ValidationIgnore
	}); err != nil {
		t.Fatal(err)
	}
	return &ready
}

// A node holds a message back and publishes it ten heartbeats later. It doesn't send it to the peers that have
// shown in one of four ways that they have it, but it answers a request from one of them.
func TestHolders(t *testing.T) {
	wait := 10 * GossipSubHeartbeatInterval
	for name, tc := range map[string]struct {
		ttl  time.Duration
		want [6]int // copies to the first sender, a second sender, an announcer, a peer with an IDONTWANT, one that requests, and one that is silent
	}{
		"not remembered": {0, [6]int{1, 1, 1, 1, 1, 1}},
		"remembered":     {20 * GossipSubHeartbeatInterval, [6]int{0, 0, 0, 0, 1, 1}},
		"expired":        {5 * GossipSubHeartbeatInterval, [6]int{1, 1, 1, 1, 1, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := GossipSubPlusParams()
				params.HolderTTL = tc.ttl
				ps, peers := newNodeWithFakePeers(ctx, t, 6, WithGossipSubParams(params))
				ready := holdBack(t, ps)

				peers[0].push("large")
				time.Sleep(20 * time.Millisecond)
				peers[1].push("large")
				peers[2].announce("large")
				peers[3].dontWant("large")
				peers[4].dontWant("large")
				time.Sleep(wait)
				ready.Store(true)
				if err := ps.Publish("test", []byte("large")); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
				peers[4].request("large")
				time.Sleep(20 * time.Millisecond)
				for i, f := range peers {
					want := tc.want[i]
					if i == 4 && tc.ttl != 20*GossipSubHeartbeatInterval {
						want++ // the push, and the answer to the request
					}
					if n := f.copies("large"); n != want {
						t.Errorf("%d copies to peer %d, want %d", n, i, want)
					}
				}
				withGSRouter(ps, func(gs *GossipSubRouter) {
					if h := gs.holders; h != nil && len(h.messages)+len(h.held) != 0 {
						t.Errorf("still remembered: %d messages, %d peers", len(h.messages), len(h.held))
					}
				})
			})
		})
	}
}

// A request that comes while the message is held back takes back what the peer has shown before.
func TestHoldersRequest(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := GossipSubPlusParams()
		params.HolderTTL = time.Minute
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))
		for _, f := range peers {
			f.announce("large")
		}
		time.Sleep(20 * time.Millisecond)
		peers[0].request("large")
		time.Sleep(20 * time.Millisecond)
		if err := ps.Publish("test", []byte("large")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
		if a, b := peers[0].copies("large"), peers[1].copies("large"); a != 1 || b != 0 {
			t.Errorf("%d copies to the peer that requested the message and %d to the other one, want 1 and 0", a, b)
		}
	})
}

// The memory is limited for each peer, and it ends with an invalid message.
func TestHoldersLimit(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := GossipSubPlusParams()
		params.HolderTTL = time.Minute
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))
		if err := ps.RegisterTopicValidator("test", func(context.Context, peer.ID, *Message) ValidationResult { return ValidationReject }); err != nil {
			t.Fatal(err)
		}
		peers[0].push("invalid")
		var ids []string
		for i := range 2 * maxHeldMessages {
			ids = append(ids, fmt.Sprint(i))
		}
		peers[1].announce(ids...)
		time.Sleep(20 * time.Millisecond)
		check := func(want int) {
			withGSRouter(ps, func(gs *GossipSubRouter) {
				if n := len(gs.holders.messages); n != want || gs.holders.held[peers[1].ID()] != want || gs.holders.held[peers[0].ID()] != 0 {
					t.Errorf("%d messages, %v by peer, want %d", n, gs.holders.held, want)
				}
			})
		}
		check(maxHeldMessages)
		time.Sleep(params.HolderTTL + params.HeartbeatInterval)
		check(0)
	})
}
