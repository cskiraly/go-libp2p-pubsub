package pubsub

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

const testWindow = 400 * time.Millisecond

func requestParams() GossipSubParams {
	params := DefaultGossipSubParams()
	params.IWantWindow = testWindow
	params.OfferTTL = 30 * time.Second
	params.MaxOffersPerPeer = 100
	return params
}

// fakePeer is a peer that subscribes to a topic, records the RPCs that it gets, and otherwise does
// only what the test tells it to.
type fakePeer struct {
	host.Host
	topic string
	stop  context.CancelFunc

	mu       sync.Mutex
	write    func(*pb.RPC)
	received []receivedRPC
}

type receivedRPC struct {
	*pb.RPC
	at time.Time
}

func newFakePeer(ctx context.Context, t *testing.T, h host.Host, topic string) *fakePeer {
	f := &fakePeer{Host: h, topic: topic}
	ctx, f.stop = context.WithCancel(ctx)
	newMockGS(ctx, t, h, func(writeMsg func(*pb.RPC), rpc *pb.RPC) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.write == nil {
			f.write = writeMsg
			writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: proto.Bool(true), Topicid: &topic}}})
		}
		f.received = append(f.received, receivedRPC{proto.Clone(rpc).(*pb.RPC), time.Now()})
	})
	return f
}

func (f *fakePeer) disconnect() {
	f.stop()
	f.Close()
}

func (f *fakePeer) send(rpc *pb.RPC) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.write(rpc)
}

func (f *fakePeer) announce(mids ...string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &f.topic, MessageIDs: mids}}}})
}

func (f *fakePeer) dontWant(mids ...string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: mids}}}})
}

func (f *fakePeer) push(data ...string) {
	rpc := &pb.RPC{}
	for _, d := range data {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &f.topic, Data: []byte(d)})
	}
	f.send(rpc)
}

// requests returns the times of the RPCs that requested the message.
func (f *fakePeer) requests(mid string) (times []time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, iwant := range rpc.GetControl().GetIwant() {
			if slices.Contains(iwant.GetMessageIDs(), mid) {
				times = append(times, rpc.at)
			}
		}
	}
	return times
}

func (f *fakePeer) gotIDontWant(mid string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, idontwant := range rpc.GetControl().GetIdontwant() {
			if slices.Contains(idontwant.GetMessageIDs(), mid) {
				return true
			}
		}
	}
	return false
}

// stopSending gives the peer a send queue that nothing is sent from.
func (f *fakePeer) stopSending(ps *PubSub) *rpcQueue {
	q := newRpcQueue(10)
	withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[f.ID()] = q })
	return q
}

// newNodeWithFakePeers returns a router that is subscribed to a topic and connected to n fake peers.
// The ID of a message is its data.
func newNodeWithFakePeers(ctx context.Context, t *testing.T, n int, opts ...Option) (*PubSub, []*fakePeer) {
	const topic = "test"
	hosts := getDefaultHosts(t, n+1)
	opts = append([]Option{
		WithMessageIdFn(func(m *pb.Message) string { return string(m.Data) }),
		WithMessageSignaturePolicy(StrictNoSign),
	}, opts...)
	ps := getGossipsub(ctx, hosts[0], opts...)
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}
	peers := make([]*fakePeer, n)
	for i, h := range hosts[1:] {
		peers[i] = newFakePeer(ctx, t, h, topic)
		connect(t, hosts[0], h)
	}
	// let a heartbeat pass, so that the next one is a second away
	time.Sleep(time.Second + 200*time.Millisecond)
	return ps, peers
}

func TestRequestFromOneAnnouncerAtATime(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 3, WithGossipSubParams(requestParams()))

		type request struct {
			p  *fakePeer
			at time.Time
		}
		requests := func() (all []request) {
			for _, p := range peers {
				for _, at := range p.requests("msg") {
					all = append(all, request{p, at})
				}
			}
			slices.SortFunc(all, func(a, b request) int { return a.at.Compare(b.at) })
			return all
		}

		for _, p := range peers {
			p.announce("msg")
		}
		time.Sleep(5*testWindow - 50*time.Millisecond)

		// five windows, five requests: each peer once, then again in the same order
		all := requests()
		if len(all) != 5 {
			t.Fatalf("expected 5 requests, got %d", len(all))
		}
		for i, r := range all[1:] {
			if gap := r.at.Sub(all[i].at); gap < testWindow || gap > testWindow+20*time.Millisecond {
				t.Errorf("expected request %d to be one window after the last one, not %s", i+1, gap)
			}
		}
		if all[0].p == all[1].p || all[1].p == all[2].p || all[0].p == all[2].p {
			t.Error("expected the first three requests to go to different peers")
		}
		if all[3].p != all[0].p || all[4].p != all[1].p {
			t.Error("expected the next requests to go to the peers asked longest ago")
		}

		// no more requests once the message has arrived
		all[4].p.push("msg")
		time.Sleep(3 * testWindow)
		if n := len(requests()); n != 5 {
			t.Errorf("expected no requests after the message arrived, got %d", n-5)
		}
	})
}

func TestRequestSamePeerAgain(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		_, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(params))

		// the peer keeps announcing the message, and answers only so many requests for it
		for range 10 {
			peers[0].announce("msg")
			time.Sleep(testWindow)
		}
		if n := len(peers[0].requests("msg")); n != params.GossipRetransmission {
			t.Errorf("expected %d requests, got %d", params.GossipRetransmission, n)
		}
	})
}

func TestRequestAfterDisconnect(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[0].disconnect()
		time.Sleep(20 * time.Millisecond)

		if n := len(peers[0].requests("msg")); n != 1 {
			t.Errorf("expected 1 request to the first announcer, got %d", n)
		}
		if n := len(peers[1].requests("msg")); n != 1 {
			t.Errorf("expected 1 request to the other one as soon as the first is gone, got %d", n)
		}
	})
}

func TestRequestWaitsInSendQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		// nothing takes the RPCs out of this queue
		stuck := newRpcQueue(10)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[0].ID()] = stuck })

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(3 * testWindow)

		if n := len(peers[1].requests("msg")); n != 0 {
			t.Errorf("expected no other request while the first waits in the send queue, got %d", n)
		}
	})
}

func TestRequestDroppedByFullSendQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		var queue *rpcQueue
		withGSRouter(ps, func(gs *GossipSubRouter) {
			queue = gs.p.peers[peers[0].ID()]
			gs.p.peers[peers[0].ID()] = newRpcQueue(0) // takes nothing
		})

		// the first announcer can't be asked: the router doesn't keep trying, and asks the other one
		peers[0].announce("a", "b")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			if n := gs.iasked[peers[0].ID()]; n != 2 {
				t.Errorf("expected 1 attempt for each of the 2 messages, got %d in all", n)
			}
		})
		peers[1].announce("a")
		time.Sleep(20 * time.Millisecond)
		if n := len(peers[1].requests("a")); n != 1 {
			t.Errorf("expected 1 request to the other announcer, got %d", n)
		}

		// and the first one again at the next heartbeat
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[0].ID()] = queue })
		time.Sleep(time.Second)
		if n := len(peers[0].requests("b")); n == 0 {
			t.Error("expected the dropped request to be sent after the next heartbeat")
		}
	})
}

func TestRequestLimitPerHeartbeat(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IWantWindow = 10 * time.Second
		params.MaxIHaveLength = 2
		_, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(params))

		mids := []string{"a", "b", "c"}
		requested := func() (n int) {
			for _, mid := range mids {
				n += len(peers[0].requests(mid))
			}
			return n
		}

		peers[0].announce("a")
		peers[0].announce("b", "c")
		time.Sleep(20 * time.Millisecond)
		if n := requested(); n != 2 {
			t.Errorf("expected 2 requests within a heartbeat, got %d", n)
		}
		time.Sleep(time.Second)
		if n := requested(); n != 3 {
			t.Errorf("expected the last request after the next heartbeat, got %d requests", n)
		}
	})
}

// What allowed a request when the message was announced may have changed when the window ends.
func TestRetryChecksAgain(t *testing.T) {
	for name, change := range map[string]func(gs *GossipSubRouter, p peer.ID){
		"topic left":      func(gs *GossipSubRouter, _ peer.ID) { gs.Leave("test") },
		"score too low":   func(gs *GossipSubRouter, _ peer.ID) { gs.gossipThreshold = 1 },
		"message arrived": func(gs *GossipSubRouter, _ peer.ID) { gs.p.markDelivered("msg") },
		"offer too old":   func(gs *GossipSubRouter, _ peer.ID) { gs.params.OfferTTL = testWindow / 2 },
		"no stream":       func(gs *GossipSubRouter, p peer.ID) { delete(gs.peers, p) },
		"nothing changed": nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))

				peers[0].announce("msg")
				time.Sleep(20 * time.Millisecond)
				expected := 2
				if change != nil {
					withGSRouter(ps, func(gs *GossipSubRouter) { change(gs, peers[0].ID()) })
					expected = 1
				}
				time.Sleep(testWindow)
				if n := len(peers[0].requests("msg")); n != expected {
					t.Errorf("expected %d requests, got %d", expected, n)
				}
			})
		})
	}
}

func TestRetriesToOnePeerShareAnRPC(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		mids := []string{"a", "b", "c"}
		for _, p := range peers {
			p.announce(mids...)
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(testWindow)

		for _, p := range peers {
			rpcs := make(map[time.Time]bool)
			for _, mid := range mids {
				for _, at := range p.requests(mid) {
					rpcs[at] = true
				}
			}
			if len(rpcs) != 1 {
				t.Errorf("expected all requests to a peer in 1 RPC, got %d", len(rpcs))
			}
		}
	})
}

// A peer breaks its promise to answer only if the request has been sent to it.
func TestRequestPromise(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()), WithPeerScore(
			&PeerScoreParams{AppSpecificScore: func(peer.ID) float64 { return 0 }, DecayInterval: time.Second, DecayToZero: 0.01},
			&PeerScoreThresholds{GossipThreshold: -1, PublishThreshold: -2, GraylistThreshold: -3}))
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[0].ID()] = newRpcQueue(0) }) // takes nothing

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.gossipTracer.Lock()
			defer gs.gossipTracer.Unlock()
			for i, expected := range []int{0, 1} {
				if n := len(gs.gossipTracer.peerPromises[peers[i].ID()]); n != expected {
					t.Errorf("expected %d promises of peer %d, got %d", expected, i, n)
				}
			}
		})
	})
}

// Two topics can have a message with the same ID.
func TestOffersInTwoTopics(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))
		if _, err := ps.Subscribe("other"); err != nil {
			t.Fatal(err)
		}

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.Leave("test") })
		peers[1].topic = "other"
		peers[1].announce("msg")
		time.Sleep(testWindow)
		if n := len(peers[1].requests("msg")); n != 1 {
			t.Errorf("expected 1 request in the topic that the router is still in, got %d", n)
		}
	})
}

func TestOfferLimits(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.MaxOffersPerPeer = 2
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))

		offers := func() (n int) {
			withGSRouter(ps, func(gs *GossipSubRouter) {
				gs.requests.Lock()
				defer gs.requests.Unlock()
				for _, m := range gs.requests.messages {
					n += len(m.offers)
				}
				counted := 0
				for _, c := range gs.requests.offers {
					counted += c
				}
				if counted != n {
					t.Errorf("counted %d offers of the peers, but %d are stored", counted, n)
				}
			})
			return n
		}

		peers[0].announce("a", "b", "c")
		peers[1].announce("d")
		time.Sleep(20 * time.Millisecond)
		if n := offers(); n != 3 {
			t.Errorf("expected 2 offers of the first peer and 1 of the second, got %d", n)
		}

		// a message that arrives makes room for another offer
		peers[1].push("a", "b")
		time.Sleep(20 * time.Millisecond)
		if n := offers(); n != 1 {
			t.Errorf("expected no offers of the messages that arrived, got %d in all", n)
		}

		// a peer keeps a message in its cache for HistoryLength heartbeats
		time.Sleep(time.Duration(params.HistoryLength+1) * params.HeartbeatInterval)
		if n := offers(); n != 0 {
			t.Errorf("expected all offers to expire, got %d", n)
		}
	})
}

// blockValidation is an option with which a validation worker is busy with its first message until
// release is called.
func blockValidation() (opt Option, release func()) {
	blocked := make(chan struct{})
	validator := func(context.Context, peer.ID, *Message) bool {
		<-blocked
		return true
	}
	return WithDefaultValidator(validator, WithValidatorInline(true)), func() { close(blocked) }
}

func TestRequestAfterFullValidationQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		block, release := blockValidation()
		defer release()
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()), block,
			WithValidateWorkers(1), WithValidateQueueSize(1))

		// one message is being validated, one fills the queue, and the third one is lost, as is another
		// copy of the second
		for _, data := range []string{"first", "second", "third", "second"} {
			peers[0].push(data)
			time.Sleep(20 * time.Millisecond)
		}
		peers[1].announce("first", "second", "third")
		time.Sleep(20 * time.Millisecond)
		for mid, expected := range map[string]int{"first": 0, "second": 0, "third": 1} {
			if n := len(peers[1].requests(mid)); n != expected {
				t.Errorf("expected %d requests for the %s message, got %d", expected, mid, n)
			}
		}

		// the answer is lost too: the next request goes out when the window ends
		peers[0].announce("third")
		peers[1].push("third")
		time.Sleep(testWindow / 2)
		if n := len(peers[0].requests("third")); n != 0 {
			t.Errorf("expected no request within the window, got %d", n)
		}
		time.Sleep(testWindow / 2)
		if n := len(peers[0].requests("third")); n != 1 {
			t.Errorf("expected 1 request after the window, got %d", n)
		}
	})
}

func TestRequestAfterThrottledValidation(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		block, release := blockValidation()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()), block,
			WithValidateWorkers(1), WithValidateThrottle(0)) // no validation in the background
		err := ps.RegisterTopicValidator("test", func(context.Context, peer.ID, *Message) bool { return true })
		if err != nil {
			t.Fatal(err)
		}

		// the first message is being validated, and the second one waits
		peers[0].push("first", "second")
		time.Sleep(time.Second)
		peers[1].announce("second")
		time.Sleep(2 * testWindow)
		if n := len(peers[1].requests("second")); n != 0 {
			t.Errorf("expected no request while a copy waits, got %d", n)
		}

		release()
		time.Sleep(20 * time.Millisecond)
		if n := len(peers[1].requests("second")); n != 1 {
			t.Errorf("expected 1 request as soon as the copy is lost, got %d", n)
		}
	})
}

// After a lost copy, the peers that were told IDONTWANT are asked last.
func TestRequestAfterIDontWant(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IDontWantMessageThreshold = 1
		ps, peers := newNodeWithFakePeers(ctx, t, 10, WithGossipSubParams(params),
			WithValidateThrottle(0), // loses every message
			WithDefaultValidator(func(context.Context, peer.ID, *Message) bool { return true }))

		// all peers but the one that sent the copy, and those that the mesh has no room for, are told
		peers[0].push("msg")
		time.Sleep(20 * time.Millisecond)
		var told, others []*fakePeer
		for _, p := range peers {
			if p.gotIDontWant("msg") {
				told = append(told, p)
			} else {
				others = append(others, p)
			}
		}
		if len(told) == 0 || len(others) < 2 {
			t.Fatalf("expected an IDONTWANT at some peers, got it at %d of %d", len(told), len(peers))
		}

		for _, p := range told {
			p.announce("msg")
		}
		time.Sleep(20 * time.Millisecond) // the first of them is asked, as nobody else offers it
		for _, p := range others {
			p.announce("msg")
		}
		time.Sleep(time.Duration(len(others)) * (testWindow + 10*time.Millisecond))
		for _, p := range others {
			if n := len(p.requests("msg")); n != 1 {
				t.Errorf("expected 1 request to a peer that wasn't told, got %d", n)
			}
		}
		n := 0
		for _, p := range told {
			n += len(p.requests("msg"))
		}
		if n != 1 {
			t.Errorf("expected 1 request to the peers that were told, got %d", n)
		}

		// the peer that was asked first had a reason not to answer
		withGSRouter(ps, func(gs *GossipSubRouter) {
			for _, p := range told {
				if _, parked := gs.requests.parked[p.ID()]; parked {
					t.Error("expected a peer that was told IDONTWANT not to be parked")
				}
			}
		})
	})
}

// A peer that doesn't answer is asked last, until it answers again.
func TestRequestLastFromSilentPeers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))
		parked := func() (n int) {
			withGSRouter(ps, func(gs *GossipSubRouter) { n = len(gs.requests.parked) })
			return n
		}

		// Both peers offer a message. The first one is asked and is silent, the second one answers.
		silent, answering := peers[0], peers[1]
		silent.announce("first")
		time.Sleep(20 * time.Millisecond)
		answering.announce("first")
		time.Sleep(testWindow)
		answering.push("first")
		time.Sleep(20 * time.Millisecond)
		if n := parked(); n != 1 {
			t.Fatalf("expected 1 parked peer, got %d", n)
		}

		// it is asked if nobody else offers the message
		silent.announce("second")
		time.Sleep(20 * time.Millisecond)
		if n := len(silent.requests("second")); n != 1 {
			t.Errorf("expected 1 request to the only peer that offers the message, got %d", n)
		}

		// a copy that it wasn't asked for changes nothing, even if it had offered the message
		answering.announce("unasked")
		time.Sleep(20 * time.Millisecond)
		silent.announce("unasked")
		time.Sleep(20 * time.Millisecond)
		silent.push("unasked")
		time.Sleep(20 * time.Millisecond)
		if n := parked(); n != 1 {
			t.Errorf("expected the peer to be parked after an unasked message, got %d parked peers", n)
		}

		// a copy of the message that it owes does, although another copy came first
		silent.push("first")
		time.Sleep(20 * time.Millisecond)
		if n := parked(); n != 0 {
			t.Errorf("expected no parked peer after the answer, got %d", n)
		}
	})
}

// A peer that is slow with one message but delivers another isn't parked.
func TestAnsweringPeerIsNotParked(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))
		peers[0].announce("a", "b")
		time.Sleep(20 * time.Millisecond)
		peers[0].push("a")
		time.Sleep(testWindow)
		if n := len(peers[0].requests("b")); n != 2 {
			t.Errorf("expected 2 requests for the missing message, got %d", n)
		}
		withGSRouter(ps, func(gs *GossipSubRouter) {
			if n := len(gs.requests.parked); n != 0 {
				t.Errorf("expected no parked peer, got %d", n)
			}
		})
	})
}

// Among several offers, a retry goes to a peer that isn't parked.
func TestRetryAvoidsParkedPeers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 10, WithGossipSubParams(requestParams()))
		good := peers[7]
		withGSRouter(ps, func(gs *GossipSubRouter) {
			for _, p := range peers[1:] {
				if p != good {
					gs.requests.parked[p.ID()] = "another message"
				}
			}
		})
		for _, p := range peers {
			p.announce("msg")
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(testWindow)
		if n := len(good.requests("msg")); n != 1 {
			t.Errorf("expected 1 request to the peer that isn't parked, got %d", n)
		}
	})
}

// A peer ignores requests until its record of the IDONTWANT expires. If nobody else offers the message,
// the router keeps requesting it from the peer until then.
func TestRequestUntilIDontWantExpires(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IDontWantMessageThreshold = 1
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params),
			WithValidateThrottle(0), // loses every message
			WithDefaultValidator(func(context.Context, peer.ID, *Message) bool { return true }))

		peers[0].push("msg")
		time.Sleep(20 * time.Millisecond)
		if !peers[1].gotIDontWant("msg") {
			t.Fatal("expected an IDONTWANT")
		}
		peers[1].announce("msg")
		windows := params.GossipRetransmission + 2
		time.Sleep(time.Duration(windows)*testWindow - testWindow/2)
		if n := len(peers[1].requests("msg")); n != windows {
			t.Errorf("expected a request in each of the %d windows, got %d", windows, n)
		}
	})
}

// The router requests a message again only when it has lost all copies that it got, in whatever order.
func TestRequestAfterSeveralCopies(t *testing.T) {
	losses := []func(rt *requestTracker, msg *Message){
		func(rt *requestTracker, msg *Message) { rt.RejectMessage(msg, RejectInvalidSignature) },
		func(rt *requestTracker, msg *Message) { rt.DuplicateMessage(msg) },
		func(rt *requestTracker, msg *Message) { rt.RejectMessage(msg, RejectValidationThrottled) },
	}
	for first := range losses {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))

			var copies []*Message
			for range losses {
				copies = append(copies, &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("msg")}})
			}
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.requests.arrived(copies) })
			peers[0].announce("msg")
			for i := range losses {
				time.Sleep(20 * time.Millisecond)
				if n := len(peers[0].requests("msg")); n != 0 {
					t.Errorf("expected no request after losing %d copies, got %d", i, n)
				}
				lose := (first + i) % len(losses)
				withGSRouter(ps, func(gs *GossipSubRouter) { losses[lose](gs.requests, copies[lose]) })
			}
			time.Sleep(20 * time.Millisecond)
			if n := len(peers[0].requests("msg")); n != 1 {
				t.Errorf("expected 1 request after losing all copies, got %d", n)
			}
		})
	}
}

// The router keeps nothing about its own messages, and nothing about others once they have arrived.
func TestRequestTrackerForgets(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))
		stored := func() (n int) {
			withGSRouter(ps, func(gs *GossipSubRouter) {
				gs.requests.Lock()
				defer gs.requests.Unlock()
				n = len(gs.requests.messages) + len(gs.requests.offers)
			})
			return n
		}

		ps.Publish("test", []byte("own"))
		peers[0].announce("other")
		time.Sleep(5 * time.Millisecond)
		peers[0].push("other")
		time.Sleep(20 * time.Millisecond)
		if n := stored(); n != 0 {
			t.Errorf("expected nothing to be stored, got %d entries", n)
		}

		// a message that a peer has announced before the router publishes it
		peers[0].announce("own and announced")
		time.Sleep(5 * time.Millisecond)
		ps.Publish("test", []byte("own and announced"))
		time.Sleep(time.Second)
		if n := stored(); n != 0 {
			t.Errorf("expected nothing to be stored after a heartbeat, got %d entries", n)
		}
	})
}

// A network in which some nodes are in nobody's mesh gets every message to everyone, and nobody gets
// the answers of several peers.
func TestRequestsInNetwork(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const nodes, outside, messages = 20, 5, 20

		hosts := getDefaultHosts(t, nodes)
		var subs []*Subscription
		var psubs []*PubSub
		received := make([]int, nodes) // full copies, written by the event loop of each node
		for i, h := range hosts {
			params := requestParams()
			if i < outside {
				// these nodes only pull
				params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0
			}
			tracer := &mockRawTracer{onRecvRPC: func(rpc *RPC) { received[i] += len(rpc.Publish) }}
			ps := getGossipsub(ctx, h, WithGossipSubParams(params), WithRawTracer(tracer))
			sub, err := ps.Subscribe("test")
			if err != nil {
				t.Fatal(err)
			}
			psubs, subs = append(psubs, ps), append(subs, sub)
		}
		connectAll(t, hosts)
		time.Sleep(2 * time.Second)
		for i := range outside {
			withGSRouter(psubs[i], func(gs *GossipSubRouter) {
				if n := len(gs.mesh["test"]); n != 0 {
					t.Errorf("expected node %d to have no mesh, got %d peers", i, n)
				}
			})
		}

		for i := range messages {
			data := fmt.Appendf(nil, "message %d", i)
			if err := psubs[outside+i%(nodes-outside)].Publish("test", data); err != nil {
				t.Fatal(err)
			}
			for _, sub := range subs {
				assertReceive(t, sub, data)
			}
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		for i := range outside {
			if received[i] != messages {
				t.Errorf("expected node %d to get %d copies, got %d", i, messages, received[i])
			}
		}
	})
}

// Late answers count at most once for each peer and heartbeat, but the promises that are still open can break at
// the next one. So a peer that never answers loses score as fast as one that announces a message at each heartbeat.
func TestMaxBrokenPromises(t *testing.T) {
	for name, tc := range map[string]struct {
		limit    int
		answer   bool // after 4 s; otherwise never
		announce []time.Duration
		want     float64
	}{
		"no limit, late":  {0, true, make([]time.Duration, 40), 40},
		"limit, late":     {1, true, make([]time.Duration, 40), 1},
		"limit of three":  {3, true, make([]time.Duration, 40), 3},
		"limit, never":    {1, false, make([]time.Duration, 40), 1},
		"two heartbeats":  {1, false, []time.Duration{0, 0, time.Second, time.Second}, 2},
		"three of a peer": {1, false, []time.Duration{0, time.Second, 2 * time.Second}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := requestParams()
				params.MaxIHaveMessages = PushPullIHaves
				params.MaxBrokenPromises = tc.limit
				// the router requests all messages at once, and each request is an RPC of its own
				ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params), WithPeerOutboundQueueSize(100), WithPeerScore(
					&PeerScoreParams{
						AppSpecificScore:       func(peer.ID) float64 { return 0 },
						BehaviourPenaltyWeight: -1,
						BehaviourPenaltyDecay:  0.999999,
						DecayInterval:          time.Hour,
						DecayToZero:            0.01,
					},
					&PeerScoreThresholds{GossipThreshold: -1e9, PublishThreshold: -1e9, GraylistThreshold: -1e9}))
				start := time.Now()
				var ids []string
				for i, at := range tc.announce {
					time.Sleep(time.Until(start.Add(at)))
					ids = append(ids, fmt.Sprintf("late-%d", i))
					peers[0].announce(ids[i])
				}
				if tc.answer {
					time.Sleep(time.Until(start.Add(4*time.Second + 100*time.Millisecond)))
					peers[0].push(ids...)
				}
				time.Sleep(time.Until(start.Add(10 * time.Second)))
				withGSRouter(ps, func(gs *GossipSubRouter) {
					gs.score.Lock()
					defer gs.score.Unlock()
					for i, want := range []float64{tc.want, 0} {
						if n := gs.score.peerStats[peers[i].ID()].behaviourPenalty; n != want {
							t.Errorf("the penalty of peer %d is %.0f, want %.0f", i, n, want)
						}
					}
				})
			})
		})
	}
}
