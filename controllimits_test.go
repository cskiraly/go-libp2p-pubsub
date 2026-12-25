package pubsub

import (
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// TestIHaveOnlyLimit checks that IDONTWANTs use up MaxIHaveMessages, except under WithIHaveOnlyLimit,
// and that IHAVEs use it up either way.
func TestIHaveOnlyLimit(t *testing.T) {
	for _, only := range []bool{false, true} {
		synctestTest(t, func(t *testing.T) {
			var opts []Option
			if only {
				opts = append(opts, WithIHaveOnlyLimit())
			}
			ownGossipNode(t, opts, []peer.ID{"a"}, func(ps *PubSub, gs *GossipSubRouter, _ map[peer.ID]*rpcQueue) {
				const topic = "t"
				gs.mesh[topic] = make(map[peer.ID]struct{})
				tp := topic
				for range gs.params.MaxIHaveMessages {
					gs.handleIHave("a", &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"x"}}}})
				}
				asked := gs.handleIHave("a", &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &tp, MessageIDs: []string{"wanted"}}}})
				if (len(asked) == 1) != only {
					t.Errorf("IHAVE-only limit %v: %d requests after %d IDONTWANTs", only, len(asked), gs.params.MaxIHaveMessages)
				}
				for range gs.params.MaxIHaveMessages {
					asked = gs.handleIHave("a", &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &tp, MessageIDs: []string{"another"}}}})
				}
				if len(asked) != 0 {
					t.Errorf("IHAVE-only limit %v: asked past the limit", only)
				}
				// The first IHAVE and the ones after it, less those within the limit.
				ignored := int64(gs.params.MaxIHaveMessages + 1)
				if only {
					ignored -= int64(gs.params.MaxIHaveMessages)
				}
				if s, ok := ps.ControlLimitStats(); !ok || s.IHaveRPCs != ignored {
					t.Errorf("IHAVE-only limit %v: counted %+v, want %d RPCs ignored", only, s, ignored)
				}
			})
		})
	}
}

// TestControlLimitStats checks the counts of what is ignored at the limits on the ids asked of a peer
// and on its IDONTWANTs.
func TestControlLimitStats(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		params := DefaultGossipSubParams()
		params.MaxIDontWantMessages, params.MaxIDontWantLength = 2, 3
		ownGossipNode(t, []Option{WithGossipSubParams(params)}, []peer.ID{"a"}, func(ps *PubSub, gs *GossipSubRouter, _ map[peer.ID]*rpcQueue) {
			idontwant := &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{"1", "2"}}, {MessageIDs: []string{"3", "4", "5"}}}}
			for range 5 {
				gs.handleIDontWant("a", idontwant)
			}
			gs.iasked["a"] = params.MaxIHaveLength
			gs.handleIHave("a", ihaveOf("t", "wanted"))
			gs.handleIHave("a", idontwant) // no IHAVE in it: nothing is ignored
			if s, _ := ps.ControlLimitStats(); s != (ControlLimitStat{IHaveRPCs: 1, IDontWantRPCs: 3, IDontWantIDs: 4}) {
				t.Errorf("counted %+v, want 1 RPC of IHAVEs, 3 of IDONTWANTs, and 2 ids of each of the other 2", s)
			}
			if n := len(gs.unwanted["a"]); n != 3 {
				t.Errorf("%d ids unwanted, want 3", n)
			}
		})
	})
}
