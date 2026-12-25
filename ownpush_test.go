package pubsub

import (
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// TestOwnPushTrace checks what a node reports that it owes as it publishes: the answers that wait and
// the one being written, and no forwarded message. A forwarded message isn't a publication.
func TestOwnPushTrace(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		var ahead []OwnPushAhead
		opts := []Option{WithOwnPushTrace(func(a OwnPushAhead) { ahead = append(ahead, a) })}
		ownGossipNode(t, opts, []peer.ID{"p"}, func(ps *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
			ps.topics["t"] = map[peer.ID]peerTopicState{"p": {}}
			gs.mesh["t"] = map[peer.ID]struct{}{"p": {}}
			defer delete(ps.topics, "t")
			defer delete(gs.mesh, "t")

			ask := &RPC{from: "p"}
			ask.Control = &pb.ControlMessage{Iwant: []*pb.ControlIWant{{}}}
			for _, data := range []string{"one", "two", "three"} {
				m := ownMessage(gs, "t", data)
				gs.mcache.Put(m)
				ask.Control.Iwant[0].MessageIDs = []string{gs.p.idGen.ID(m)}
				gs.HandleRPC(ask)
			}
			if _, err := q["p"].Pop(t.Context()); err != nil {
				t.Fatal(err)
			}
			forward := ownMessage(gs, "t", "forward")
			forward.ReceivedFrom = "other"
			gs.Publish(forward)
			gs.Publish(ownMessage(gs, "t", "own"))
		})
		if len(ahead) != 1 {
			t.Fatalf("traced %+v, want one publication", ahead)
		}
		a := ahead[0]
		if a.Topic != "t" || a.Size != 3 || a.Waiting != 2 || a.Writing != 1 || a.WritingBytes == 0 || a.WaitingBytes <= a.WritingBytes {
			t.Errorf("traced %+v, want two answers waiting and one being written", a)
		}
	})
}
