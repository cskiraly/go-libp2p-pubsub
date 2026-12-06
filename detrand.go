package pubsub

import (
	"fmt"
	"math/rand"
	"sort"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Deterministic randomness, for simulations.
//
// The router's random choices (which peers join a mesh, which peers get gossip, which ids are
// announced or asked for, which PX records are tried) shuffle lists built from Go maps with the
// global math/rand source, and the order in which a message is pushed to its peers is a map's
// order. Two runs over the same network therefore grow different meshes. WithDeterministicRand
// makes these choices a function of a seed: each list is first sorted by a key that is the same in
// every run, then shuffled with a source local to the router, and pushes go out in such a shuffled
// order. A peer's key is its first known address, since peer IDs are new keys in every run while a
// simulated network gives each node the same address each time.
//
// It seeds the router's choices only: the same lists are drawn from, with the same probabilities,
// and no message, field or rule of the protocol changes. Without it the router uses the global
// source as before.

// WithDeterministicRand draws the router's random choices from a source seeded with seed.
func WithDeterministicRand(seed int64) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("deterministic rand requires a gossipsub router")
		}
		gs.rng = rand.New(rand.NewSource(seed))
		return nil
	}
}

// peerKeys gives each peer the key it is sorted by: its first known address, or its id when it has
// none. Each key is looked up once per shuffle.
func (gs *GossipSubRouter) peerKeys(peers []peer.ID) map[peer.ID]string {
	keys := make(map[peer.ID]string, len(peers))
	for _, p := range peers {
		if _, ok := keys[p]; ok {
			continue
		}
		k := string(p)
		if addrs := gs.p.host.Peerstore().Addrs(p); len(addrs) > 0 {
			k = addrs[0].String()
		}
		keys[p] = k
	}
	return keys
}

// fisherYates swaps each element with one drawn at or before it, from the router's source.
func fisherYates(rng *rand.Rand, n int, swap func(i, j int)) {
	for i := 0; i < n; i++ {
		swap(i, rng.Intn(i+1))
	}
}

func (gs *GossipSubRouter) shufflePeers(peers []peer.ID) {
	if gs.rng == nil {
		shufflePeers(peers)
		return
	}
	keys := gs.peerKeys(peers)
	sort.Slice(peers, func(i, j int) bool { return keys[peers[i]] < keys[peers[j]] })
	fisherYates(gs.rng, len(peers), func(i, j int) { peers[i], peers[j] = peers[j], peers[i] })
}

func (gs *GossipSubRouter) shuffleStrings(lst []string) {
	if gs.rng == nil {
		shuffleStrings(lst)
		return
	}
	sort.Strings(lst)
	fisherYates(gs.rng, len(lst), func(i, j int) { lst[i], lst[j] = lst[j], lst[i] })
}

func (gs *GossipSubRouter) shufflePeerInfo(peers []*pb.PeerInfo) {
	if gs.rng == nil {
		shufflePeerInfo(peers)
		return
	}
	sort.Slice(peers, func(i, j int) bool { return string(peers[i].GetPeerID()) < string(peers[j].GetPeerID()) })
	fisherYates(gs.rng, len(peers), func(i, j int) { peers[i], peers[j] = peers[j], peers[i] })
}

// pushOrder lists the peers a message is pushed to, in the order the pushes leave: the map's own
// order, or under WithDeterministicRand a seeded shuffle of the sorted peers.
func (gs *GossipSubRouter) pushOrder(set map[peer.ID]struct{}) []peer.ID {
	peers := make([]peer.ID, 0, len(set))
	for p := range set {
		peers = append(peers, p)
	}
	if gs.rng != nil {
		gs.shufflePeers(peers)
	}
	return peers
}
