package pubsub

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"
)

// copyCounter counts the copies of messages that arrive.
type copyCounter struct {
	noopRawTracer
	copies atomic.Int64
}

func (c *copyCounter) RecvRPC(rpc *RPC) {
	c.copies.Add(int64(len(rpc.GetPublish())))
}

// copiesPerNode publishes large messages in a small network, checks that they all get everywhere, and
// returns the mean number of copies of a message that a node received.
func copiesPerNode(t *testing.T, params GossipSubParams) float64 {
	const (
		nodes    = 30
		messages = 10
		size     = 50_000
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var counter copyCounter
	hosts := getDefaultHosts(t, nodes)
	routers := getGossipsubs(ctx, hosts, WithGossipSubParams(params), WithRawTracer(&counter), WithFloodPublish(false))
	subs := make([]*Subscription, nodes)
	for i, ps := range routers {
		sub, err := ps.Subscribe("test")
		if err != nil {
			t.Fatal(err)
		}
		subs[i] = sub
	}
	denseConnect(t, hosts)
	time.Sleep(3 * time.Second)

	for i := range messages {
		data := binary.BigEndian.AppendUint32(make([]byte, 0, size), uint32(i))
		if err := routers[i%nodes].Publish("test", data[:size]); err != nil {
			t.Fatal(err)
		}
		time.Sleep(700 * time.Millisecond)
	}
	time.Sleep(3 * time.Second)

	for i, sub := range subs {
		got := make(map[uint32]bool)
		for len(sub.ch) > 0 {
			msg := <-sub.ch
			got[binary.BigEndian.Uint32(msg.GetData())] = true
		}
		if len(got) != messages {
			t.Errorf("expected node %d to get %d messages, got %d", i, messages, len(got))
		}
	}
	return float64(counter.copies.Load()) / messages / (nodes - 1)
}

func TestPlusDeliversToAll(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		t.Logf("a node got %.2f copies of a message", copiesPerNode(t, GossipSubPlusParams()))
	})
}

func TestPushPullSavesCopies(t *testing.T) {
	var plus, pushPull float64
	synctestTest(t, func(t *testing.T) { plus = copiesPerNode(t, GossipSubPlusParams()) })
	synctestTest(t, func(t *testing.T) {
		pushPull = copiesPerNode(t, GossipSubPushPullParams(func(string, int) bool { return true }))
	})
	t.Logf("a node got %.2f copies of a message with Gossipsub-Plus, and %.2f with Gossipsub-PushPull", plus, pushPull)
	if pushPull > 0.75*plus {
		t.Error("expected fewer copies with Gossipsub-PushPull")
	}
}
