package pubsub

import (
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// maxHeldMessages is the number of messages for which the router remembers that a peer has them.
const maxHeldMessages = 1024

// holders remembers which peers have a message that the router hasn't forwarded yet. The router usually
// forwards a message as soon as it is validated, but the application can hold it back, for example until it
// has the data to validate it, and publish it later. By then many peers have it.
//
// A peer shows that it has a message when it sends a copy, announces it (IHAVE) or doesn't want it
// (IDONTWANT). A peer that claims this falsely keeps the message from itself.
type holders struct {
	noopRawTracer
	gs  *GossipSubRouter
	ttl time.Duration

	sync.Mutex
	messages map[string]*heldMessage
	// number of messages that each peer is remembered for
	held map[peer.ID]int
}

type heldMessage struct {
	expires time.Time
	peers   map[peer.ID]bool // true if the peer has sent an IDONTWANT
}

func newHolders(gs *GossipSubRouter) *holders {
	return &holders{
		gs:       gs,
		ttl:      gs.params.HolderTTL,
		messages: make(map[string]*heldMessage),
		held:     make(map[peer.ID]int),
	}
}

// add notes that p has the message, unless the router has forwarded it already.
func (h *holders) add(p peer.ID, mid string, idontwant bool) {
	if h == nil || h.gs.p.deliveredMessages.Has(mid) {
		return
	}

	h.Lock()
	defer h.Unlock()

	m, ok := h.messages[mid]
	if ok {
		if before, ok := m.peers[p]; ok {
			m.peers[p] = before || idontwant
			return
		}
	}
	if h.held[p] >= maxHeldMessages {
		return
	}
	if !ok {
		m = &heldMessage{expires: time.Now().Add(h.ttl), peers: make(map[peer.ID]bool)}
		h.messages[mid] = m
	}
	m.peers[p] = idontwant
	h.held[p]++
}

// has tells whether p has shown that it has the message, and whether it did so with an IDONTWANT.
func (h *holders) has(p peer.ID, mid string) (has, idontwant bool) {
	if h == nil {
		return false, false
	}

	h.Lock()
	defer h.Unlock()

	if m, ok := h.messages[mid]; ok {
		idontwant, has = m.peers[p]
	}
	return has, idontwant
}

// any tells whether any peer has shown that it has the message.
func (h *holders) any(mid string) bool {
	if h == nil {
		return false
	}

	h.Lock()
	defer h.Unlock()

	m, ok := h.messages[mid]
	return ok && len(m.peers) > 0
}

// remove notes that p lacks the message after all, because it requests it.
func (h *holders) remove(p peer.ID, mid string) {
	if h == nil {
		return
	}

	h.Lock()
	defer h.Unlock()

	if m, ok := h.messages[mid]; ok {
		if _, ok := m.peers[p]; ok {
			delete(m.peers, p)
			h.release(p)
		}
	}
}

// forget drops what is known of a message that the router has forwarded, or never will.
func (h *holders) forget(mid string) {
	if h == nil {
		return
	}

	h.Lock()
	defer h.Unlock()

	if m, ok := h.messages[mid]; ok {
		h.drop(mid, m)
	}
}

// expire drops the messages that the router has remembered for its HolderTTL. Called at the heartbeat.
func (h *holders) expire() {
	if h == nil {
		return
	}

	h.Lock()
	defer h.Unlock()

	now := time.Now()
	for mid, m := range h.messages {
		if !now.Before(m.expires) {
			h.drop(mid, m)
		}
	}
}

func (h *holders) drop(mid string, m *heldMessage) {
	for p := range m.peers {
		h.release(p)
	}
	delete(h.messages, mid)
}

func (h *holders) release(p peer.ID) {
	h.held[p]--
	if h.held[p] == 0 {
		delete(h.held, p)
	}
}

var _ RawTracer = (*holders)(nil)

// DuplicateMessage is called for each copy that comes after the first one.
func (h *holders) DuplicateMessage(msg *Message) {
	if msg.ReceivedFrom != h.gs.p.host.ID() {
		h.add(msg.ReceivedFrom, h.gs.p.idGen.ID(msg), false)
	}
}

// RejectMessage drops an invalid message. One that is ignored can still be published later.
func (h *holders) RejectMessage(msg *Message, reason string) {
	if reason == RejectValidationFailed {
		h.forget(h.gs.p.idGen.ID(msg))
	}
}
