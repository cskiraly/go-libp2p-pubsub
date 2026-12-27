package pubsub

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// extensionOpts are what a router needs before WithPushPullExtension, and the option itself.
func extensionOpts() []Option {
	params := DefaultGossipSubParams()
	params.MaxIHaveMessages = PushPullIHaves
	return []Option{WithGossipSubParams(params), WithIHaveOnlyLimit(), WithIWantDiscipline(200 * time.Millisecond), WithOfferTable(nil), WithPushPullExtension()}
}

// TestPushPullExtensionSplit checks that a relay with the extension announces only to the mesh peers
// that have it, and pushes to the others, on top of its r pushes or as a part of them.
func TestPushPullExtensionSplit(t *testing.T) {
	peers := []peer.ID{"a", "b", "c", "d", "e", "f"}
	for name, c := range map[string]struct {
		said           []peer.ID
		own, off       bool // off: the relay doesn't have the extension
		silent         bool // WithPushPullByExtension: the relay heeds the extension and doesn't say it
		counted        bool // WithPushesCounted
		r              int  // 0: 1
		pushes, offers int
	}{
		"nobody has it":                 {pushes: 6},
		"half have it":                  {said: []peer.ID{"b", "d", "e"}, pushes: 4, offers: 2},
		"one has it, within r":          {said: []peer.ID{"c"}, pushes: 6},
		"all have it":                   {said: peers, pushes: 1, offers: 5},
		"the publisher":                 {said: peers, own: true, pushes: 6},
		"a relay that doesn't have it":  {said: []peer.ID{"b"}, off: true, pushes: 1, offers: 5},
		"half have it, counted":         {said: []peer.ID{"b", "d", "e"}, counted: true, pushes: 3, offers: 3},
		"five have it, counted, r 2":    {said: peers[1:], counted: true, r: 2, pushes: 2, offers: 4},
		"all have it, counted":          {said: peers, counted: true, pushes: 1, offers: 5},
		"nobody has it, counted":        {counted: true, pushes: 6},
		"half have it, unsaid":          {said: []peer.ID{"b", "d", "e"}, silent: true, pushes: 4, offers: 2},
		"half have it, unsaid, counted": {said: []peer.ID{"b", "d", "e"}, silent: true, counted: true, pushes: 3, offers: 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				opts := []Option{WithPushPull(anyTopic, max(c.r, 1))}
				if c.silent {
					opts = append(opts, WithPushPullByExtension())
				} else if !c.off {
					opts = append(opts, extensionOpts()...)
				}
				if c.counted {
					opts = append(opts, WithPushesCounted())
				}
				ownGossipNode(t, opts, peers, func(_ *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					if says := gs.extensions.myExtensions.PushPull; says != (!c.off && !c.silent) {
						t.Errorf("the relay says the extension: %t", says)
					}
					defer meshOf(gs, "t", peers)()
					for _, p := range c.said {
						gs.extensions.peerExtensions[p] = PeerExtensions{PushPull: true}
						defer delete(gs.extensions.peerExtensions, p)
					}
					m := relayed(gs, "t", "message")
					if c.own {
						m = ownMessage(gs, "t", "message")
					}
					gs.Publish(m)
					pushes, offers := 0, 0
					for _, p := range peers {
						n, h := drain(t, q[p])
						pushes, offers = pushes+n, offers+h
						if h > 0 && !c.off && !slices.Contains(c.said, p) {
							t.Errorf("an announcement to %s, which doesn't have the extension", p)
						}
					}
					if pushes != c.pushes || offers != c.offers {
						t.Errorf("%d pushes and %d announcements, want %d and %d", pushes, offers, c.pushes, c.offers)
					}
				})
			})
		})
	}
}

// TestPushPullExtensionOptions checks what the option refuses, and that a router without it knows of no peers.
func TestPushPullExtensionOptions(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		hosts := getDefaultHosts(t, 6)
		ps := getGossipsub(t.Context(), hosts[0])
		if err := WithPushPullExtension()(ps); err == nil {
			t.Error("accepted at gossipsub's limit of IHAVEs")
		}
		if _, ok := ps.PushPullPeers(); ok {
			t.Error("peers without the option")
		}
		params := DefaultGossipSubParams()
		params.MaxIHaveMessages = PushPullIHaves
		if err := WithPushPullExtension()(getGossipsub(t.Context(), hosts[1], WithGossipSubParams(params))); err == nil {
			t.Error("accepted with a limit that counts every RPC with a control message")
		}
		if err := WithPushPullExtension()(getGossipsub(t.Context(), hosts[3], WithGossipSubParams(params), WithIHaveOnlyLimit())); err == nil {
			t.Error("accepted on a router that asks every announcer")
		}
		if err := WithPushPullExtension()(getGossipsub(t.Context(), hosts[4], WithGossipSubParams(params), WithIHaveOnlyLimit(), WithIWantDiscipline(time.Second))); err == nil {
			t.Error("accepted on a router that forgets the other announcers")
		}
		full := getGossipsub(t.Context(), hosts[5], extensionOpts()...)
		if n, ihaveOnly, ok := full.IHaveLimit(); n != PushPullIHaves || !ihaveOnly || !ok {
			t.Errorf("a limit of %d IHAVEs, alone %t, known %t", n, ihaveOnly, ok)
		}
		if err := WithPushPullExtension()(getPubsub(t.Context(), hosts[2])); err == nil {
			t.Error("accepted on a router other than gossipsub's")
		}
		if err := WithPushPullByExtension()(ps); err == nil {
			t.Error("heeds the peers' extension without push-pull")
		}
		if err := WithPushesCounted()(ps); err == nil {
			t.Error("counts pushes without push-pull and the extension")
		}
	})
}

// TestPushPullExtensionMixed publishes in a network where every other node has the extension. The nodes
// learn it from each other's first message, every node gets every message, and no node without the
// extension is announced to between heartbeats.
func TestPushPullExtensionMixed(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		const n, msgs = 20, 10
		ctx := t.Context()
		hosts := getDefaultHosts(t, n)
		has := func(i int) bool { return i%2 == 0 }
		ids := make(map[peer.ID]int)
		var psubs []*PubSub
		var subs []*Subscription
		var toOthers, toThose atomic.Int64 // IHAVEs received by the nodes without and with the extension
		for i := range n {
			ids[hosts[i].ID()] = i
			count := &mockRawTracer{onRecvRPC: func(rpc *RPC) {
				if len(rpc.GetControl().GetIhave()) == 0 {
					return
				}
				if has(i) {
					toThose.Add(1)
				} else {
					toOthers.Add(1)
				}
			}}
			// D is the whole network, so that no peer outside the mesh is left for the heartbeat's gossip.
			params := DefaultGossipSubParams()
			params.D, params.Dlo, params.Dhi, params.Dscore, params.Dout = n, n-1, 2*n, 1, 1
			opts := []Option{WithFloodPublish(false), WithRawTracer(count), WithIWantDiscipline(200 * time.Millisecond), WithOfferTable(nil)}
			if has(i) {
				params.MaxIHaveMessages = PushPullIHaves
				opts = append(opts, WithGossipSubParams(params), WithIHaveOnlyLimit(), WithPushPull(anyTopic, 2), WithAnnounceLimit(PushPullIHaves), WithPushPullExtension())
			} else {
				opts = append(opts, WithGossipSubParams(params))
			}
			ps := getGossipsub(ctx, hosts[i], opts...)
			sub, err := ps.Subscribe("t")
			if err != nil {
				t.Fatal(err)
			}
			psubs, subs = append(psubs, ps), append(subs, sub)
		}
		connectAll(t, hosts)
		time.Sleep(3 * time.Second)
		for i, ps := range psubs {
			said, ok := ps.PushPullPeers()
			if ok != has(i) {
				t.Errorf("node %d: peers %t, has the extension %t", i, ok, has(i))
			}
			if ok && len(said) != n/2-1 {
				t.Errorf("node %d knows %d peers with the extension, want %d", i, len(said), n/2-1)
			}
			for _, p := range said {
				if !has(ids[p]) {
					t.Errorf("node %d takes node %d for one with the extension", i, ids[p])
				}
			}
		}
		for m := range msgs {
			if err := psubs[m].Publish("t", []byte(fmt.Sprintf("message %d", m))); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		for i, sub := range subs {
			for m := range msgs {
				ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				if _, err := sub.Next(ctx); err != nil {
					t.Fatalf("node %d got %d of %d messages: %v", i, m, msgs, err)
				}
				cancel()
			}
		}
		if toOthers.Load() != 0 || toThose.Load() == 0 {
			t.Errorf("%d announcements to nodes without the extension and %d to nodes with it, want none and some", toOthers.Load(), toThose.Load())
		}
	})
}
