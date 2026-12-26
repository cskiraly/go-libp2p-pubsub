package pubsub

import (
	"fmt"
	"hash/fnv"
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

// WithIWantWithholdingShare makes this node leave a share of the requests unanswered, each drawn by a
// hash of seed, the peer that asks, the message id and how often that peer has asked for it. So the
// peer that announces delivers now and then, and the same requests fail in every run of a seed. The
// counters, when not nil, count the ids this node was asked for and could have sent, and those of them
// that it did not.
func WithIWantWithholdingShare(share float64, seed uint64, asked, withheld *atomic.Int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("iwant withholding requires a gossipsub router")
		}
		if share <= 0 || share >= 1 {
			return fmt.Errorf("iwant withholding: the share %v is not in (0, 1)", share)
		}
		gs.withholdSome = &withheldShare{share: share, seed: seed, asked: asked, withheld: withheld}
		return nil
	}
}

// withheldShare is WithIWantWithholdingShare's state.
type withheldShare struct {
	share           float64
	seed            uint64
	asked, withheld *atomic.Int64
}

// withholds reports whether the answer to p's request for mid, its nth, is left out, and counts it. A
// nil withheldShare withholds nothing.
func (s *withheldShare) withholds(p peer.ID, mid string, nth int) bool {
	if s == nil {
		return false
	}
	h := fnv.New64a()
	fmt.Fprintf(h, "%d|%d|%s|%s", s.seed, nth, string(p), mid)
	x := h.Sum64()
	// FNV's bits are not even over keys this alike, so they are mixed once more (MurmurHash3's finalizer).
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	out := float64(x>>11)/(1<<53) < s.share
	if s.asked != nil {
		s.asked.Add(1)
	}
	if out && s.withheld != nil {
		s.withheld.Add(1)
	}
	return out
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
