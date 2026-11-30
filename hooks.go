package pubsub

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// RouterHooks lets a protocol carried on gossipsub's wire run the topics it claims, with
// gossipsub's subscriptions, mesh, scoring and transport underneath.
//
// For a claimed topic, gossipsub keeps the subscription and the mesh with their upkeep, and hands
// every message it receives to Message, before the subscription check and the seen cache. It
// neither validates, caches, forwards nor gossips those messages: that is the hooks' work. The
// hooks also see the control entries of every frame in gossipsub's own phases, and send through
// the router with a receipt (HookHandle.Send).
//
// Every method runs on the router's event loop and must not block. Embed NopHooks to implement
// only some of them.
type RouterHooks interface {
	// Attach gives the hooks the router's handle, once, before any other call.
	Attach(h *HookHandle)
	// Claims reports whether the hooks run topic. It must give the same answer for a topic each
	// time it is asked.
	Claims(topic string) bool
	// Message is a message on a claimed topic, as from sent it, whether or not the node
	// subscribes to the topic. A peer the router throttles or graylists has its messages dropped
	// before this, and so is a message that gossipsub's checks before its seen cache refuse: one
	// from or through a blacklisted peer, one the signing policy refuses (under StrictNoSign, one
	// with a signature, a sequence number, a source or a key), and one that claims to be the
	// node's own. Those checks report to the router's tracers, and charge the peer as gossipsub
	// charges it for its own topics' messages.
	Message(from peer.ID, msg *pb.Message)

	// Offers, Asks and Holdings see a frame's control entries in the phase where gossipsub
	// handles their kind: IHAVE first, then IWANT, then GRAFT and PRUNE, then IDONTWANT. Each
	// returns the entries gossipsub should still handle; the slice and the entries it is given
	// may be reused for that. The IHAVEs and IWANTs of a peer below the gossip threshold reach
	// neither Offers nor Asks, as gossipsub's own handlers ignore them.
	Offers(from peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave
	Asks(from peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant
	Holdings(from peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant

	// EndAsks and EndRPC mark two points in each RPC the router handles from a peer, in this order.
	// EndAsks comes after its messages, IHAVEs and IWANTs, before the router handles its GRAFTs,
	// PRUNEs and IDONTWANTs. EndRPC comes once the router has handled all of it. Every Message,
	// Offers and Asks call an RPC causes comes before its EndAsks, and every Holdings call before
	// its EndRPC, so a hook can treat what one RPC brought as a whole, in the order of gossipsub's
	// phases. An RPC the router drops before it handles any of it (from a graylisted peer, say) has
	// neither.
	EndAsks(from peer.ID)
	EndRPC(from peer.ID)

	// PeerUp is p's outgoing stream up, with the protocol it speaks: from now on HookHandle.Send
	// can queue to p. PeerDown is the stream closed: p's queue is gone, and every RPC still in it
	// was reported dropped.
	PeerUp(p peer.ID, proto protocol.ID)
	PeerDown(p peer.ID)

	// Subscribed is a change in p's subscription to topic, any topic, once the subscription
	// filter has passed it: on when p subscribes and wasn't subscribed, off when p unsubscribes
	// and was, or when the router forgets p's subscriptions (its incoming stream closed, or it
	// went down). Each change is reported, none coalesced.
	Subscribed(p peer.ID, topic string, on bool)

	// Grafted is p put in topic's mesh, once the router has committed it; cause says how.
	// Pruned is p taken out of topic's mesh while its stream stays up: by its PRUNE, by the
	// node's Leave, or by the heartbeat. A peer whose stream closes leaves every mesh with
	// PeerDown, without a call here.
	Grafted(p peer.ID, topic string, cause GraftCause)
	Pruned(p peer.ID, topic string)

	// Heartbeat runs at the start of each of gossipsub's heartbeats, before it maintains the
	// mesh and emits gossip.
	Heartbeat()
}

// NopHooks is a RouterHooks that claims nothing and hands every entry back. Embed it in a type
// that implements only some hooks.
type NopHooks struct{}

func (NopHooks) Attach(*HookHandle)           {}
func (NopHooks) Claims(string) bool           { return false }
func (NopHooks) Message(peer.ID, *pb.Message) {}
func (NopHooks) Offers(_ peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	return ihave
}
func (NopHooks) Asks(_ peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant { return iwant }
func (NopHooks) Holdings(_ peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	return idontwant
}
func (NopHooks) EndAsks(peer.ID)                     {}
func (NopHooks) EndRPC(peer.ID)                      {}
func (NopHooks) PeerUp(peer.ID, protocol.ID)         {}
func (NopHooks) PeerDown(peer.ID)                    {}
func (NopHooks) Subscribed(peer.ID, string, bool)    {}
func (NopHooks) Grafted(peer.ID, string, GraftCause) {}
func (NopHooks) Pruned(peer.ID, string)              {}
func (NopHooks) Heartbeat()                          {}

// GraftCause is how a peer came into a topic's mesh.
type GraftCause uint8

const (
	// GraftAccepted: the router accepted the peer's GRAFT.
	GraftAccepted GraftCause = iota + 1
	// GraftJoined: the node joined the topic and grafted the peer.
	GraftJoined
	// GraftHeartbeat: the heartbeat's upkeep grafted the peer.
	GraftHeartbeat
)

// meshGrafted tells the hooks that p is in topic's mesh.
func (gs *GossipSubRouter) meshGrafted(p peer.ID, topic string, cause GraftCause) {
	if gs.hooks != nil {
		gs.hooks.Grafted(p, topic, cause)
	}
}

// meshPruned tells the hooks that p left topic's mesh.
func (gs *GossipSubRouter) meshPruned(p peer.ID, topic string) {
	if gs.hooks != nil {
		gs.hooks.Pruned(p, topic)
	}
}

// WithRouterHooks runs hooks in the gossipsub router.
func WithRouterHooks(hooks RouterHooks) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("pubsub router is not gossipsub")
		}
		gs.hooks = hooks
		return nil
	}
}

// HookHandle is the router's side, as the hooks see it. Its methods run on the router's event
// loop (from a hook, or from a function given to Do), except Do itself.
type HookHandle struct {
	gs *GossipSubRouter

	mu      sync.Mutex
	pending []func()
	posted  bool
}

// The reasons Send refuses an RPC. ErrQueueFull, a full queue, is the one that can pass.
var (
	ErrNoPeerQueue = errors.New("no send queue for the peer")
	ErrRPCTooLarge = errors.New("rpc over the size limits")
	ErrRPCQueued   = errors.New("rpc already queued with a receipt")
)

// Send queues rpc to p, after the RPCs queued before it, or ahead of the non-urgent ones where
// urgent, and returns nil if p's queue took it. It doesn't add gossipsub's pending control and
// never splits rpc. It refuses an RPC to a peer with no queue (ErrNoPeerQueue), one over the size
// limits (ErrRPCTooLarge), and any RPC when the queue is full (ErrQueueFull).
//
// Send takes rpc: the caller must not change it or send it again, and a second Send of an RPC
// that carries a receipt is refused (ErrRPCQueued). done, if not nil, is called once for an RPC
// the queue took: with nil once it is written to the stream, or with the write's error, on the
// writer's goroutine; or with ErrQueueClosed if the queue closed first, on the event loop, while
// the router closes the queue. done must not block or call the PubSub. When the PubSub shuts
// down, done may not be called; Done says when it has.
func (h *HookHandle) Send(p peer.ID, rpc *RPC, urgent bool, done func(error)) error {
	gs := h.gs
	if rpc.done != nil {
		return ErrRPCQueued
	}
	q, ok := gs.p.peers[p]
	if !ok {
		gs.tracer.DropRPC(rpc, p)
		return ErrNoPeerQueue
	}
	if rpc.exceedsSizeLimits(gs.p.maxMessageSize, gs.p.maxControlMessageSize) {
		gs.tracer.DropRPC(rpc, p)
		return ErrRPCTooLarge
	}
	rpc.done = done
	var err error
	if urgent {
		err = q.UrgentPush(rpc, false)
	} else {
		err = q.Push(rpc, false)
	}
	if err != nil {
		rpc.done = nil
		gs.tracer.DropRPC(rpc, p)
		return err
	}
	gs.tracer.SendRPC(rpc, p)
	return nil
}

// Done is closed when the PubSub's context ends. It signals the shutdown, not its end: the router's
// loop may still finish an event, or start one already pending, so a hook, or a function given to
// Do, may run for a short while after Done closes. A hook must not free what it uses on Done.
func (h *HookHandle) Done() <-chan struct{} { return h.gs.p.ctx.Done() }

// Mesh is topic's mesh: its peers, in no order. It never includes fanout peers.
func (h *HookHandle) Mesh(topic string) []peer.ID {
	m := h.gs.mesh[topic]
	out := make([]peer.ID, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// Peers is the peers subscribed to topic, sorted.
func (h *HookHandle) Peers(topic string) []peer.ID {
	m := h.gs.p.topics[topic]
	out := make([]peer.ID, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// Up is the peers whose outgoing stream is up, each with the protocol it speaks: those PeerUp told
// of and PeerDown hasn't since. Hooks that start after peers came up read their state here.
func (h *HookHandle) Up() map[peer.ID]protocol.ID {
	return maps.Clone(h.gs.peers)
}

// Score is p's score under the router's peer scoring, 0 without it.
func (h *HookHandle) Score(p peer.ID) float64 { return h.gs.score.Score(p) }

// Thresholds is the router's score thresholds (WithPeerScore), all 0 without peer scoring. The
// router itself ignores the offers and asks of a peer below the gossip threshold, and every RPC of
// one below the graylist threshold; the hooks apply the others where they choose peers.
func (h *HookHandle) Thresholds() PeerScoreThresholds {
	gs := h.gs
	return PeerScoreThresholds{
		GossipThreshold:             gs.gossipThreshold,
		PublishThreshold:            gs.publishThreshold,
		GraylistThreshold:           gs.graylistThreshold,
		AcceptPXThreshold:           gs.acceptPXThreshold,
		OpportunisticGraftThreshold: gs.opportunisticGraftThreshold,
	}
}

// Validated is the hooks' verdict on msg, which from sent on a claimed topic and the hooks validated
// as the first copy of its id. The router's tracers, its peer score among them, see it as they see a
// message of gossipsub's own validation pipeline: ValidationAccept delivers it (a first delivery,
// P2, and the mesh deliveries of the copies traced before), ValidationReject rejects it (an invalid
// message, P4), and ValidationIgnore ignores it. Gossipsub neither delivers it to the topic's
// subscribers nor forwards it: that stays the hooks' work.
func (h *HookHandle) Validated(from peer.ID, msg *pb.Message, result ValidationResult) {
	m := &Message{Message: msg, ReceivedFrom: from}
	t := h.gs.p.tracer
	t.ValidateMessage(m)
	switch result {
	case ValidationAccept:
		t.DeliverMessage(m)
	case ValidationReject:
		t.RejectMessage(m, RejectValidationFailed)
	case ValidationIgnore:
		t.RejectMessage(m, RejectValidationIgnored)
	}
}

// Unwanted reports whether p sent an IDONTWANT for id that gossipsub still keeps.
func (h *HookHandle) Unwanted(p peer.ID, id string) bool {
	_, ok := h.gs.unwanted[p][computeChecksum(id)]
	return ok
}

// Subscribed reports whether the node subscribes to topic or relays it: whether gossipsub has
// joined topic for the node's own sake.
func (h *HookHandle) Subscribed(topic string) bool {
	return len(h.gs.p.mySubs[topic]) > 0 || h.gs.p.myRelays[topic] > 0
}

// Do runs f on the router's event loop, after the functions given to Do before it. It never
// blocks, and may be called from any goroutine other than the loop's. Once Done is closed, f is
// dropped and never runs.
func (h *HookHandle) Do(f func()) {
	if h.gs.p.ctx.Err() != nil {
		return
	}
	h.mu.Lock()
	h.pending = append(h.pending, f)
	post := !h.posted
	h.posted = true
	h.mu.Unlock()
	if !post {
		return
	}
	go func() {
		select {
		case h.gs.p.eval <- h.run:
		case <-h.gs.p.ctx.Done():
		}
	}()
}

// run runs the functions given to Do so far, in order, and drops those not started when Done
// closes. The loop's.
func (h *HookHandle) run() {
	h.mu.Lock()
	fs := h.pending
	h.pending, h.posted = nil, false
	h.mu.Unlock()
	for _, f := range fs {
		if h.gs.p.ctx.Err() != nil {
			return
		}
		f()
	}
}

// claimed reports whether the hooks run topic.
func (gs *GossipSubRouter) claimed(topic string) bool {
	return gs.hooks != nil && gs.hooks.Claims(topic)
}

// claimMessage hands msg, on a topic the hooks run, to the hooks.
func (gs *GossipSubRouter) claimMessage(from peer.ID, msg *pb.Message) {
	gs.hooks.Message(from, msg)
}

// messageClaimer is a router whose hooks may take messages before the subscription check.
type messageClaimer interface {
	claimed(topic string) bool
	claimMessage(from peer.ID, msg *pb.Message)
}

// peerSubscribed tells the hooks of a change in p's subscription to topic.
func (gs *GossipSubRouter) peerSubscribed(p peer.ID, topic string, on bool) {
	if gs.hooks != nil {
		gs.hooks.Subscribed(p, topic, on)
	}
}

// subscriptionWatcher is a router whose hooks are told of each peer's subscription changes.
type subscriptionWatcher interface {
	peerSubscribed(p peer.ID, topic string, on bool)
}
