package pubsub

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// ownGossipNode runs f on the event loop of a node with opts, with the queues of the peers named.
func ownGossipNode(t *testing.T, opts []Option, peers []peer.ID, f func(ps *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue)) {
	t.Helper()
	ps := getGossipsub(t.Context(), getDefaultHosts(t, 1)[0], opts...)
	done := make(chan struct{})
	ps.eval <- func() {
		defer close(done)
		gs := ps.rt.(*GossipSubRouter)
		queues := make(map[peer.ID]*rpcQueue)
		for _, p := range peers {
			queues[p] = newRpcQueue(64)
			gs.p.peers[p] = queues[p]
			gs.peers[p] = GossipSubID_v12
			defer delete(gs.p.peers, p)
			defer delete(gs.peers, p)
		}
		f(ps, gs, queues)
	}
	<-done
}

func ownMessage(gs *GossipSubRouter, topic, data string) *Message {
	self := gs.p.host.ID()
	return &Message{Message: &pb.Message{Data: []byte(data), Topic: &topic, From: []byte(self), Seqno: []byte(data)}, ReceivedFrom: self}
}

// drain empties a queue and counts its messages and IHAVE ids.
func drain(t *testing.T, q *rpcQueue) (messages, ihaves int) {
	t.Helper()
	for q.queue.Len() > 0 {
		rpc, err := q.Pop(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		messages += len(rpc.GetPublish())
		for _, h := range rpc.GetControl().GetIhave() {
			ihaves += len(h.GetMessageIDs())
		}
	}
	return messages, ihaves
}

// TestOwnGossipAfterPush checks that a node announces its own message only once its pushes of it have
// been written, at HistoryGossip heartbeats from then on, and after HistoryLength - HistoryGossip
// heartbeats whatever is unwritten.
func TestOwnGossipAfterPush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		params := DefaultGossipSubParams()
		wait := params.HistoryLength - params.HistoryGossip
		ps := getGossipsub(t.Context(), getDefaultHosts(t, 1)[0], WithGossipSubParams(params), WithOwnGossipAfterPush())
		done := make(chan struct{})
		ps.eval <- func() {
			defer close(done)
			gs := ps.rt.(*GossipSubRouter)
			q := newRpcQueue(8)
			gs.p.peers["p"] = q
			defer delete(gs.p.peers, "p")
			topic := "t"
			put := func(data string, from peer.ID) *Message {
				m := &Message{Message: &pb.Message{Data: []byte(data), Topic: &topic, From: []byte(from), Seqno: []byte(data)}, ReceivedFrom: from}
				gs.cacheMessage(m)
				return m
			}
			beat := func() []string {
				gs.releaseOwnGossip()
				ids := gs.mcache.GetGossipIDs(topic)
				gs.mcache.Shift()
				return ids
			}
			want := func(step string, got []string, n int) {
				t.Helper()
				if len(got) != n {
					t.Errorf("%s: %d ids announced, want %d", step, len(got), n)
				}
			}
			pop := func() {
				if _, err := q.Pop(t.Context()); err != nil {
					t.Error(err)
				}
			}

			put("another's", "q")
			want("a message of another publisher", beat(), 1)
			for range params.HistoryGossip {
				beat()
			}

			m := put("own", gs.p.host.ID())
			if _, ok := gs.mcache.Get(gs.p.idGen.ID(m)); !ok {
				t.Error("an own message that waits can't be served")
			}
			for range 2 {
				if err := q.Push(rpcWithMessages(m.Message), false); err != nil {
					t.Error(err)
				}
			}
			want("both pushes queued", beat(), 0)
			pop()
			pop()
			want("the last push being written", beat(), 0)
			answer := rpcWithMessages(m.Message)
			answer.answer = true
			if err := q.Push(answer, false); err != nil {
				t.Error(err)
			}
			pop() // the writer is back: the pushes have left, an answer is being written
			for i := range params.HistoryGossip {
				want(fmt.Sprintf("heartbeat %d after the pushes", i+1), beat(), 1)
			}
			want("after the last announcement", beat(), 0)

			put("never pushed", gs.p.host.ID())
			want("a message with no push", beat(), 1)
			for range params.HistoryGossip {
				beat()
			}

			m = put("stuck", gs.p.host.ID())
			if err := q.Push(rpcWithMessages(m.Message), false); err != nil {
				t.Error(err)
			}
			for range wait {
				want("a push that never leaves", beat(), 0)
			}
			for range params.HistoryGossip {
				want("the longest wait is over", beat(), 1)
			}
			if s, _ := ps.OwnGossipStats(); s.Held != int64(2+wait) || s.Late != 1 {
				t.Errorf("counted %+v, want %d held and 1 late", s, 2+wait)
			}
		}
		<-done
	})
}

// TestOwnGossipWait checks when a message whose push never leaves is announced: after the longest wait,
// or once enough peers have shown it.
func TestOwnGossipWait(t *testing.T) {
	const longest = 9
	for name, c := range map[string]struct {
		showing int
		show    []peer.ID
		waits   int // heartbeats before the first announcement
	}{
		"nobody shows it":           {showing: 2, waits: longest},
		"one peer twice, two asked": {showing: 2, show: []peer.ID{"a", "a"}, waits: longest},
		"two peers, two asked":      {showing: 2, show: []peer.ID{"a", "b"}, waits: 1},
		"two peers, none counts":    {showing: 0, show: []peer.ID{"a", "b"}, waits: longest},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				var got []OwnGossipRelease
				params := DefaultGossipSubParams()
				opts := []Option{WithGossipSubParams(params), WithOwnGossipAfterPush(), WithOwnGossipWait(longest, c.showing), WithOwnGossipTrace(func(r OwnGossipRelease) { got = append(got, r) })}
				ownGossipNode(t, opts, []peer.ID{"stuck"}, func(ps *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					m := ownMessage(gs, "t", "own")
					mid := gs.p.idGen.ID(m)
					gs.cacheMessage(m)
					if err := q["stuck"].Push(rpcWithMessages(m.Message), false); err != nil {
						t.Fatal(err)
					}
					announced := 0
					for beat := range longest + params.HistoryLength + 1 {
						if beat == 1 {
							for i, p := range c.show {
								if i == 0 {
									gs.handleIDontWant(p, &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{mid}}}})
									continue
								}
								gs.ownShown(p, mid)
							}
						}
						gs.releaseOwnGossip()
						ids := gs.mcache.GetGossipIDs("t")
						if len(ids) > 0 && announced == 0 && beat != c.waits {
							t.Errorf("first announced at heartbeat %d, want %d", beat, c.waits)
						}
						announced += len(ids)
						if _, ok := gs.mcache.Get(mid); !ok && beat <= c.waits+params.HistoryGossip {
							t.Errorf("heartbeat %d: the message has left the cache", beat)
						}
						gs.mcache.Shift()
					}
					if announced != params.HistoryGossip {
						t.Errorf("announced at %d heartbeats, want %d", announced, params.HistoryGossip)
					}
					if len(got) != 1 || got[0].Heartbeats != c.waits || got[0].Unwritten != 1 || got[0].Size != 3 {
						t.Errorf("trace %+v", got)
					}
					s, _ := ps.OwnGossipStats()
					if byPeers := c.waits == 1; (s.Shown == 1) != byPeers || (s.Late == 1) == byPeers {
						t.Errorf("counted %+v", s)
					}
				})
			})
		})
	}
}

// TestPushWithheldRepairedByGossip cuts one node off from every push, and checks that paced gossip by
// peer brings it a message, also with the publisher's announcement waiting for its pushes. Without
// gossip nothing does.
func TestPushWithheldRepairedByGossip(t *testing.T) {
	for _, rule := range []struct {
		name   string
		gossip bool
		opts   []Option
	}{
		{"no gossip", false, nil},
		{"spread, own after push", true, []Option{WithPacedGossipPeers(), WithOwnGossipAfterPush()}},
	} {
		t.Run(rule.name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx := t.Context()
				params := DefaultGossipSubParams()
				if !rule.gossip {
					params.Dlazy, params.GossipFactor = 0, 0
				}
				const n = 20 // more than Dhi, so the cut-off node has peers outside its mesh
				hosts := getDefaultHosts(t, n)
				cut := hosts[n-1].ID()
				var withheld atomic.Int64
				var pss []*PubSub
				var last *Subscription
				for i := range n {
					opts := append([]Option{WithGossipSubParams(params), WithFloodPublish(false), WithPacedGossip(params.HeartbeatInterval/16, 0),
						WithPushWithheld(func(p peer.ID) bool { return p == cut }, &withheld)}, rule.opts...)
					ps := getGossipsub(ctx, hosts[i], opts...)
					pss = append(pss, ps)
					sub, err := ps.Subscribe("t")
					if err != nil {
						t.Fatal(err)
					}
					last = sub
				}
				connectAll(t, hosts)
				time.Sleep(3 * time.Second)
				if err := pss[0].Publish("t", []byte("x")); err != nil {
					t.Fatal(err)
				}
				wait, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				_, err := last.Next(wait)
				if got := err == nil; got != rule.gossip {
					t.Fatalf("the cut-off node has the message: %v, want %v", got, rule.gossip)
				}
				if withheld.Load() == 0 {
					t.Fatal("nothing was withheld")
				}
			})
		})
	}
}

// TestOwnGossipShownByIHave checks that an IHAVE shows that its sender has an own message, with and
// without the disciplined IWANT.
func TestOwnGossipShownByIHave(t *testing.T) {
	for name, opts := range map[string][]Option{
		"stock IWANT":       nil,
		"disciplined IWANT": {WithIWantDiscipline(200 * time.Millisecond)},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				opts := append([]Option{WithOwnGossipAfterPush(), WithOwnGossipWait(9, 1)}, opts...)
				ownGossipNode(t, opts, []peer.ID{"stuck", "other"}, func(ps *PubSub, gs *GossipSubRouter, q map[peer.ID]*rpcQueue) {
					gs.mesh["t"] = make(map[peer.ID]struct{})
					defer delete(gs.mesh, "t")
					m := ownMessage(gs, "t", "own")
					mid := gs.p.idGen.ID(m)
					gs.p.markSeen(mid)
					gs.cacheMessage(m)
					if err := q["stuck"].Push(rpcWithMessages(m.Message), false); err != nil {
						t.Fatal(err)
					}
					gs.releaseOwnGossip()
					if ids := gs.mcache.GetGossipIDs("t"); len(ids) != 0 {
						t.Errorf("announced %v while the push waits", ids)
					}
					gs.handleIHave("other", ihaveOf("t", mid))
					gs.releaseOwnGossip()
					if ids := gs.mcache.GetGossipIDs("t"); len(ids) != 1 {
						t.Errorf("announced %v once a peer has shown the message, want it", ids)
					}
				})
			})
		})
	}
}
