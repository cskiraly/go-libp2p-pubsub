package pubsub

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	ma "github.com/multiformats/go-multiaddr"
)

// TestDeterministicRandSameSeedSameMesh grows a mesh twice over one simulated network at one seed
// and expects the same mesh at every node; a second seed must grow a different one, or the test
// could not tell seeds apart.
func TestDeterministicRandSameSeedSameMesh(t *testing.T) {
	first := detRandMesh(t, 7, "detrand")
	again := detRandMesh(t, 7, "detrand")
	if !reflect.DeepEqual(first, again) {
		t.Fatalf("seed 7 grew two meshes:\n%v\n%v", first, again)
	}
	other := detRandMesh(t, 8, "detrand")
	if reflect.DeepEqual(first, other) {
		t.Fatalf("seeds 7 and 8 grew the same mesh: %v", first)
	}
}

// TestDeterministicRandSameSeedSameMeshTwoTopics does the same with every node in two topics: the
// heartbeat must maintain them in one order in every run, or the topics take each other's draws.
func TestDeterministicRandSameSeedSameMeshTwoTopics(t *testing.T) {
	first := detRandMesh(t, 7, "detrand-a", "detrand-b")
	for i := 0; i < 3; i++ {
		if again := detRandMesh(t, 7, "detrand-a", "detrand-b"); !reflect.DeepEqual(first, again) {
			t.Fatalf("seed 7 grew two meshes in run %d:\n%v\n%v", i+2, first, again)
		}
	}
	other := detRandMesh(t, 8, "detrand-a", "detrand-b")
	if reflect.DeepEqual(first, other) {
		t.Fatalf("seeds 7 and 8 grew the same meshes: %v", first)
	}
}

// detRandMesh connects 20 nodes in a fixed graph (node i to i+1, i+2, i+3, i+5 and i+8, modulo 20:
// ten neighbours each, more than D), lets the heartbeats build a mesh on each topic, and returns
// each node's mesh in each topic as the sorted indices of its mesh peers.
func detRandMesh(t *testing.T, seed int64, topics ...string) [][][]int {
	const n = 20
	mesh := make([][][]int, len(topics))
	for k := range mesh {
		mesh[k] = make([][]int, n)
	}
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hosts := getDefaultHosts(t, n)
		psubs := getGossipsubsOptFn(ctx, hosts, func(i int, _ host.Host) []Option {
			return []Option{WithDeterministicRand(seed*1000003 + int64(i))}
		})
		for i := range hosts {
			for _, d := range []int{1, 2, 3, 5, 8} {
				connect(t, hosts[i], hosts[(i+d)%n])
			}
		}
		for _, ps := range psubs {
			for _, topic := range topics {
				if _, err := ps.Subscribe(topic); err != nil {
					t.Fatal(err)
				}
			}
		}
		time.Sleep(10 * time.Second)

		index := make(map[peer.ID]int, n)
		for i, h := range hosts {
			index[h.ID()] = i
		}
		for i, ps := range psubs {
			done := make(chan struct{})
			ps.eval <- func() {
				for k, topic := range topics {
					for p := range ps.rt.(*GossipSubRouter).mesh[topic] {
						mesh[k][i] = append(mesh[k][i], index[p])
					}
					sort.Ints(mesh[k][i])
				}
				close(done)
			}
			<-done
		}
	})
	return mesh
}

// TestDeterministicRandPeerKeyIsSmallestAddress checks the sort key of a peer: its only address when
// it has one, the smallest of its addresses as strings when it has several, whatever order the
// peerstore returns them in, and its id when it has none.
func TestDeterministicRandPeerKeyIsSmallestAddress(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		hosts := getDefaultHosts(t, 2)
		gs := &GossipSubRouter{p: &PubSub{host: hosts[0]}}
		ps := hosts[0].Peerstore()
		addrs := []string{"/ip4/10.0.0.9/udp/9000/quic-v1", "/ip4/10.0.0.10/udp/9000/quic-v1", "/ip4/10.0.0.2/udp/9000/quic-v1"}
		const smallest = "/ip4/10.0.0.10/udp/9000/quic-v1"

		one := hosts[1].ID()
		ps.ClearAddrs(one)
		ps.AddAddr(one, ma.StringCast(addrs[0]), peerstore.PermanentAddrTTL)
		if k := gs.peerKeys([]peer.ID{one})[one]; k != addrs[0] {
			t.Fatalf("one address: key %q, want %q", k, addrs[0])
		}
		for _, a := range addrs[1:] {
			ps.AddAddr(one, ma.StringCast(a), peerstore.PermanentAddrTTL)
		}
		for i := 0; i < 20; i++ {
			if k := gs.peerKeys([]peer.ID{one})[one]; k != smallest {
				t.Fatalf("three addresses: key %q, want %q", k, smallest)
			}
		}
		none := peer.ID("no-addresses")
		if k := gs.peerKeys([]peer.ID{none})[none]; k != string(none) {
			t.Fatalf("no address: key %q, want the id", k)
		}
	})
}

// TestDeterministicRandShufflesIgnoreInputOrder checks the shuffles' contract: under one seed the
// output depends on the elements, not on the order they come in; without a seed the global source
// is used.
func TestDeterministicRandShufflesIgnoreInputOrder(t *testing.T) {
	ids := make([]string, 50)
	for i := range ids {
		ids[i] = fmt.Sprintf("id-%02d", i)
	}
	infos := make([]*pb.PeerInfo, 50)
	for i := range infos {
		infos[i] = &pb.PeerInfo{PeerID: []byte(fmt.Sprintf("peer-%02d", i))}
	}
	shuffled := func(seed int64, order *rand.Rand) ([]string, []string) {
		gs := &GossipSubRouter{rng: rand.New(rand.NewSource(seed))}
		s := append([]string(nil), ids...)
		order.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] })
		gs.shuffleStrings(s)
		p := append([]*pb.PeerInfo(nil), infos...)
		order.Shuffle(len(p), func(i, j int) { p[i], p[j] = p[j], p[i] })
		gs.shufflePeerInfo(p)
		ps := make([]string, len(p))
		for i, pi := range p {
			ps[i] = string(pi.GetPeerID())
		}
		return s, ps
	}
	s1, p1 := shuffled(1, rand.New(rand.NewSource(100)))
	s2, p2 := shuffled(1, rand.New(rand.NewSource(200)))
	if !reflect.DeepEqual(s1, s2) || !reflect.DeepEqual(p1, p2) {
		t.Fatal("one seed gave two orders for one set of elements")
	}
	s3, p3 := shuffled(2, rand.New(rand.NewSource(100)))
	if reflect.DeepEqual(s1, s3) || reflect.DeepEqual(p1, p3) {
		t.Fatal("seeds 1 and 2 gave one order")
	}
	sorted := append([]string(nil), ids...)
	gs := &GossipSubRouter{}
	gs.shuffleStrings(sorted)
	if len(sorted) != len(ids) {
		t.Fatal("the global shuffle lost elements")
	}
}
