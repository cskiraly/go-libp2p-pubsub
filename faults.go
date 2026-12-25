package pubsub

import (
	"fmt"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Injected faults, for simulations.
//
// Each option makes this node misbehave in one way, so that a simulation can measure how the other
// nodes cope: pushes that never come, and requests that nobody answers. A node that runs in a real
// network never sets them. Each takes a counter, so a test can check that the fault happened.

// WithPushWithheld makes this node push nothing to the peers that from accepts, although they stay
// in its mesh. With the option on every node, the whole mesh of those peers withholds from them, and
// only gossip (an IHAVE from outside their mesh, their IWANT, the answer) can bring them a message.
// Everything else is untouched: this node's gossip, its answers, and what those peers forward. It
// covers gossipsub's forwarding to the mesh, not flood publishing. The counter, when not nil, counts
// the pushes held back.
func WithPushWithheld(from func(p peer.ID) bool, withheld *atomic.Int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("withheld pushes require a gossipsub router")
		}
		if from == nil {
			return fmt.Errorf("withheld pushes need the peers they are withheld from")
		}
		gs.pushWithheld, gs.pushesWithheldCtr = from, withheld
		return nil
	}
}

// WithIWantWithholding makes this node answer no IWANT. It still announces, pushes and sends its
// IDONTWANTs, so its peers ask it and wait: the peer that announces and does not deliver. The
// counter, when not nil, counts the message ids this node was asked for, could have sent and did
// not.
func WithIWantWithholding(withheld *atomic.Int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("iwant withholding requires a gossipsub router")
		}
		gs.withholdAnswers, gs.answersWithheldCtr = true, withheld
		return nil
	}
}

// withholdsPush reports whether a push to p is held back, and counts it.
func (gs *GossipSubRouter) withholdsPush(p peer.ID) bool {
	if gs.pushWithheld == nil || !gs.pushWithheld(p) {
		return false
	}
	if gs.pushesWithheldCtr != nil {
		gs.pushesWithheldCtr.Add(1)
	}
	return true
}

// withholdsAnswer reports whether an answer of n messages is held back, and counts them.
func (gs *GossipSubRouter) withholdsAnswer(n int) bool {
	if !gs.withholdAnswers {
		return false
	}
	if gs.answersWithheldCtr != nil {
		gs.answersWithheldCtr.Add(int64(n))
	}
	return true
}
