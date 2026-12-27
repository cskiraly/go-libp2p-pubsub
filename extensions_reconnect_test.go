package pubsub

import (
	"context"
	"io"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-msgio"
	"google.golang.org/protobuf/proto"
)

// A peer that comes back with a newer version of gossipsub declares its extensions for the first
// time. Its earlier stream, of a version without extensions, must not count as a declaration.
func TestExtensionsAfterReconnectWithNewerVersion(t *testing.T) {
	for _, first := range []protocol.ID{GossipSubID_v12, GossipSubID_v13} {
		t.Run(string(first), func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				hosts := getDefaultHosts(t, 2)
				psub := getGossipsub(ctx, hosts[0],
					WithTestExtension(TestExtensionConfig{}),
					WithPeerScore(
						&PeerScoreParams{
							AppSpecificScore:       func(peer.ID) float64 { return 0 },
							BehaviourPenaltyWeight: -1,
							BehaviourPenaltyDecay:  ScoreParameterDecay(time.Minute),
							DecayInterval:          DefaultDecayInterval,
							DecayToZero:            DefaultDecayToZero,
						},
						&PeerScoreThresholds{
							GossipThreshold:   -100,
							PublishThreshold:  -500,
							GraylistThreshold: -1000,
						}))
				gs := psub.rt.(*GossipSubRouter)
				id := hosts[1].ID()
				known := func() (ext PeerExtensions, ok bool) {
					done := make(chan struct{})
					psub.eval <- func() { ext, ok = gs.extensions.peerExtensions[id]; close(done) }
					<-done
					return ext, ok
				}

				// The peer takes our stream too, so that it has a score.
				hosts[1].SetStreamHandler(GossipSubID_v12, func(s network.Stream) { io.Copy(io.Discard, s) })
				connect(t, hosts[0], hosts[1])
				yes := true
				say := func(version protocol.ID) func() {
					s, err := hosts[1].NewStream(ctx, hosts[0].ID(), version)
					if err != nil {
						t.Fatal(err)
					}
					rpc := &pb.RPC{Control: &pb.ControlMessage{}}
					if version == GossipSubID_v13 {
						rpc.Control.Extensions = &pb.ControlExtensions{TestExtension: &yes}
					} else {
						rpc.Control.Ihave = []*pb.ControlIHave{{}}
					}
					b, err := proto.Marshal(rpc)
					if err != nil {
						t.Fatal(err)
					}
					if err := msgio.NewVarintWriter(s).WriteMsg(b); err != nil {
						t.Fatal(err)
					}
					time.Sleep(time.Second)
					return func() { s.Close(); time.Sleep(time.Second) }
				}

				closeFirst := say(first)
				closeFirst()
				if _, ok := known(); ok {
					t.Errorf("the state of a peer without a stream is still there")
				}
				say(GossipSubID_v13)
				if ext, _ := known(); !ext.TestExtension {
					t.Errorf("the extension that the peer declared is not known")
				}
				if score := gs.score.Score(id); score < 0 {
					t.Errorf("the peer's first declaration was punished: score %v", score)
				}
			})
		})
	}
}
