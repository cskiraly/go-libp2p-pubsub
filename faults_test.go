package pubsub

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// TestPushWithheld: a node whose whole mesh pushes it nothing gets a message through gossip, and
// without gossip not at all.
func TestPushWithheld(t *testing.T) {
	for _, c := range []struct {
		name   string
		gossip bool
	}{{"gossip", true}, {"no gossip", false}} {
		t.Run(c.name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx := t.Context()
				params := DefaultGossipSubParams()
				if !c.gossip {
					params.Dlazy, params.GossipFactor = 0, 0
				}
				const n = 20 // more than Dhi, so the cut-off node has peers outside its mesh
				hosts := getDefaultHosts(t, n)
				cut := hosts[n-1].ID()
				var withheld atomic.Int64
				var first *PubSub
				var last *Subscription
				for i := range n {
					ps := getGossipsub(ctx, hosts[i], WithGossipSubParams(params), WithFloodPublish(false),
						WithPushWithheld(func(p peer.ID) bool { return p == cut }, &withheld))
					if first == nil {
						first = ps
					}
					sub, err := ps.Subscribe("t")
					if err != nil {
						t.Fatal(err)
					}
					last = sub
				}
				connectAll(t, hosts)
				time.Sleep(3 * time.Second)
				if err := first.Publish("t", []byte("x")); err != nil {
					t.Fatal(err)
				}
				wait, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				_, err := last.Next(wait)
				if got := err == nil; got != c.gossip {
					t.Fatalf("the cut-off node has the message: %v, want %v", got, c.gossip)
				}
				if withheld.Load() == 0 {
					t.Fatal("nothing was withheld")
				}
			})
		})
	}
}

// TestIWantWithholding: a peer reached only by gossip gets the message from a node that answers, and
// not from one that withholds its answers, which counts the ids it was asked for.
func TestIWantWithholding(t *testing.T) {
	for _, silent := range []bool{false, true} {
		synctestTest(t, func(t *testing.T) {
			ctx := t.Context()
			params := DefaultGossipSubParams()
			params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0 // no mesh: gossip alone
			hosts := getDefaultHosts(t, 2)
			var withheld atomic.Int64
			opts := []Option{WithGossipSubParams(params), WithFloodPublish(false)}
			b := getGossipsub(ctx, hosts[1], opts...)
			if silent {
				opts = append(opts, WithIWantWithholding(&withheld))
			}
			a := getGossipsub(ctx, hosts[0], opts...)
			connect(t, hosts[0], hosts[1])
			if _, err := a.Subscribe("t"); err != nil {
				t.Fatal(err)
			}
			sub, err := b.Subscribe("t")
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			if err := a.Publish("t", []byte("x")); err != nil {
				t.Fatal(err)
			}
			wait, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			_, err = sub.Next(wait)
			if got := err == nil; got == silent {
				t.Fatalf("silent %v: the peer has the message: %v", silent, got)
			}
			if (withheld.Load() > 0) != silent {
				t.Fatalf("silent %v: %d answers withheld", silent, withheld.Load())
			}
		})
	}
}
