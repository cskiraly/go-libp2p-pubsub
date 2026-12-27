package pubsub

import (
	"context"
	"slices"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestSpreadGossip(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const topic, steps, nPeers = "test", 4, 10

		params := DefaultGossipSubParams()
		// no mesh, so all peers get gossip
		params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0
		params.GossipFactor = 1
		params.GossipSteps = steps

		hosts := getDefaultHosts(t, nPeers+1)
		ps := getGossipsub(ctx, hosts[0], WithGossipSubParams(params))
		if _, err := ps.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
		var peers []*fakePeer
		for _, h := range hosts[1:] {
			peers = append(peers, newFakePeer(ctx, t, h, topic))
			connect(t, hosts[0], h)
		}
		time.Sleep(time.Second + 200*time.Millisecond)

		// The next heartbeat gossips about a message, for the first of HistoryGossip times. It has some
		// other gossip for each peer, which goes out in the same RPC.
		published := time.Now()
		if err := ps.Publish(topic, []byte("data")); err != nil {
			t.Fatal(err)
		}
		other := "other"
		withGSRouter(ps, func(gs *GossipSubRouter) {
			for p := range gs.peers {
				gs.enqueueGossip(p, &pb.ControlIHave{TopicID: &other, MessageIDs: []string{"id"}})
			}
		})
		time.Sleep(2*time.Second - 300*time.Millisecond)

		var times []time.Time
		for _, p := range peers {
			p.mu.Lock()
			n := 0
			for _, rpc := range p.received {
				if ihaves := rpc.GetControl().GetIhave(); len(ihaves) > 0 {
					n++
					times = append(times, rpc.at)
					if len(ihaves) != 2 {
						t.Errorf("expected the gossip of both topics in 1 RPC, got %d topics", len(ihaves))
					}
				}
			}
			p.mu.Unlock()
			if n != 1 {
				t.Errorf("expected 1 RPC with gossip for each peer in a heartbeat, got %d", n)
			}
		}

		// 10 peers in 4 steps: 2, 3, 2 and 3
		slices.SortFunc(times, time.Time.Compare)
		perStep := make([]int, steps)
		for _, at := range times {
			step := int(at.Sub(times[0]) / (params.HeartbeatInterval / steps))
			if step >= steps {
				t.Fatalf("got gossip %s after the publication, past the next heartbeat", at.Sub(published))
			}
			perStep[step]++
		}
		if !slices.Equal(perStep, []int{2, 3, 2, 3}) {
			t.Errorf("expected 2, 3, 2 and 3 peers in the steps, got %v", perStep)
		}
	})
}

func TestSpreadGossipNeedsCache(t *testing.T) {
	params := DefaultGossipSubParams()
	params.GossipSteps = 4
	if err := params.validate(); err != nil {
		t.Error(err)
	}
	params.HistoryGossip = params.HistoryLength
	if err := params.validate(); err == nil {
		t.Error("expected gossip about messages that leave the cache to be refused")
	}
}
