package pubsub

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"google.golang.org/protobuf/proto"
)

// writeLog records each Write's length and the bytes of all of them.
type writeLog struct {
	b      bytes.Buffer
	writes []int
	failAt int // the Write (1-based) that fails, 0 for none
}

func (w *writeLog) Write(p []byte) (int, error) {
	w.writes = append(w.writes, len(p))
	if len(w.writes) == w.failAt {
		return 0, errors.New("write failed")
	}
	return w.b.Write(p)
}

// stockBytes is what the stock sender writes for r: its length prefix and its marshal.
func stockBytes(t *testing.T, r *pb.RPC) []byte {
	t.Helper()
	m, err := proto.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return append(binary.AppendUvarint(nil, uint64(len(m))), m...)
}

// checkChunked writes r chunked and checks the bytes against the stock sender's, and the Writes:
// one for an RPC of at most chunkSize bytes, else each at most chunkSize unless it is a single part
// larger than that. It returns the Writes' lengths.
func checkChunked(t *testing.T, r *pb.RPC) []int {
	t.Helper()
	want := stockBytes(t, r)
	_, f0 := ChunkedRPCStats()
	var w writeLog
	n, err := writeRPCChunked(&w, r, uint64(proto.Size(r)))
	if err != nil {
		t.Fatal(err)
	}
	if _, f1 := ChunkedRPCStats(); f1 != f0 {
		t.Fatalf("%d RPCs fell back to a whole write", f1-f0)
	}
	if n != len(want) || !bytes.Equal(w.b.Bytes(), want) {
		t.Fatalf("wrote %d bytes, want %d; equal %v", n, len(want), bytes.Equal(w.b.Bytes(), want))
	}
	if len(want) <= chunkSize && len(w.writes) != 1 {
		t.Fatalf("an RPC of %d bytes took %d writes", len(want), len(w.writes))
	}
	var maxPart int
	for _, m := range r.Publish {
		maxPart = max(maxPart, proto.Size(&pb.RPC{Publish: []*pb.Message{m}}))
	}
	for _, k := range w.writes {
		if k > chunkSize && k > maxPart {
			t.Fatalf("a write of %d bytes, over the chunk size and the largest part (%d)", k, maxPart)
		}
	}
	return w.writes
}

// bigRPC is randRPC with enough publish messages of the given payloads to pass minBytes, and an
// unknown field and the test extension sometimes.
func bigRPC(r *rand.Rand, payloads [][]byte, minBytes int) *pb.RPC {
	rpc := randRPC(r, payloads)
	for proto.Size(rpc) < minBytes {
		s := "t7"
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &s, Data: payloads[r.Intn(len(payloads))], Seqno: []byte{byte(len(rpc.Publish))}})
	}
	if r.Intn(2) == 0 {
		rpc.TestExtension = &pb.TestExtension{}
	}
	if r.Intn(2) == 0 {
		// field 99, varint 300: an unknown field, which protobuf-go writes after the known ones
		rpc.ProtoReflect().SetUnknown(binary.AppendUvarint(binary.AppendUvarint(nil, 99<<3), 300))
	}
	return rpc
}

// TestChunkedWriteMatchesStock: for small and large RPCs, the chunked sender writes the stock
// sender's bytes, in one Write up to chunkSize and in Writes of at most chunkSize above it.
func TestChunkedWriteMatchesStock(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	payloads := [][]byte{
		bytes.Repeat([]byte{1}, 2548),   // a vote
		bytes.Repeat([]byte{2}, 266000), // an aggregate
		bytes.Repeat([]byte{3}, 70),
	}
	var chunkedWrites int
	for i := range 200 {
		var rpc *pb.RPC
		if i%2 == 0 {
			rpc = randRPC(r, payloads)
		} else {
			rpc = bigRPC(r, payloads, 1+r.Intn(4<<20))
		}
		if w := checkChunked(t, rpc); len(w) > 1 {
			chunkedWrites++
		}
	}
	if chunkedWrites < 50 {
		t.Fatalf("only %d RPCs were written in pieces", chunkedWrites)
	}
	// a part larger than a chunk: written alone
	big := &pb.RPC{Publish: []*pb.Message{
		{Data: bytes.Repeat([]byte{4}, 2548)},
		{Data: bytes.Repeat([]byte{5}, 900<<10)},
		{Data: bytes.Repeat([]byte{6}, 2548)},
	}}
	if w := checkChunked(t, big); len(w) != 3 || w[1] <= chunkSize {
		t.Fatalf("writes %v, want three with the large part alone in the second", w)
	}
}

// TestChunkedWriteBoundary: an RPC of exactly chunkSize bytes with its prefix goes in one Write, one
// of chunkSize+1 in two.
func TestChunkedWriteBoundary(t *testing.T) {
	two := func(d int) *pb.RPC {
		return &pb.RPC{Publish: []*pb.Message{{Data: make([]byte, 1000)}, {Data: make([]byte, d)}}}
	}
	total := func(d int) int { return len(stockBytes(t, two(d))) }
	lo, hi := 0, chunkSize // the largest d with total(d) <= chunkSize
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if total(mid) <= chunkSize {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	if total(lo) != chunkSize || total(lo+1) != chunkSize+1 {
		t.Fatalf("no payload gives exactly %d: %d, %d", chunkSize, total(lo), total(lo+1))
	}
	if w := checkChunked(t, two(lo)); len(w) != 1 {
		t.Fatalf("%d bytes: writes %v, want one", chunkSize, w)
	}
	if w := checkChunked(t, two(lo+1)); len(w) != 2 {
		t.Fatalf("%d bytes: writes %v, want two", chunkSize+1, w)
	}
}

// TestChunkedWriteKnowsRPCFields: rpcRest copies every field of RPC after publish. A new field
// makes the parts not add up, and the sender writes such RPCs whole (ChunkedRPCStats' fallback):
// this test names the change first.
func TestChunkedWriteKnowsRPCFields(t *testing.T) {
	fs := (&pb.RPC{}).ProtoReflect().Descriptor().Fields()
	var got []int
	for i := range fs.Len() {
		got = append(got, int(fs.Get(i).Number()))
	}
	want := []int{1, 2, 3, 10, 6492434}
	if len(got) != len(want) {
		t.Fatalf("RPC's fields %v, rpcRest knows %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("RPC's fields %v, rpcRest knows %v", got, want)
		}
	}
}

// TestChunkedWriteError: a failed Write ends the RPC with its error and no further Writes.
func TestChunkedWriteError(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	rpc := bigRPC(r, [][]byte{bytes.Repeat([]byte{1}, 266000)}, 3<<20)
	w := writeLog{failAt: 2}
	if _, err := writeRPCChunked(&w, rpc, uint64(proto.Size(rpc))); err == nil || len(w.writes) != 2 {
		t.Fatalf("err %v after %d writes, want an error after 2", err, len(w.writes))
	}
}

// TestChunkedWriteGossipsub: with chunked writes on, gossipsub delivers messages whose RPCs are over
// a chunk (a single part above it, so the oversize path too), and the counter sees them.
func TestChunkedWriteGossipsub(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		SetChunkedRPCWrite(true)
		defer SetChunkedRPCWrite(false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 3)
		psubs := getGossipsubs(ctx, hosts)
		var subs []*Subscription
		for _, ps := range psubs {
			sub, err := ps.Subscribe("chunked")
			if err != nil {
				t.Fatal(err)
			}
			subs = append(subs, sub)
		}
		connectAll(t, hosts)
		time.Sleep(2 * time.Second)

		c0, f0 := ChunkedRPCStats()
		for i := range 3 {
			msg := bytes.Repeat([]byte{byte(i + 1)}, 600<<10)
			if err := psubs[i].Publish("chunked", msg); err != nil {
				t.Fatal(err)
			}
			for _, sub := range subs {
				got, err := sub.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Data, msg) {
					t.Fatalf("message %d: got %d bytes, not the published ones", i, len(got.Data))
				}
			}
		}
		c1, f1 := ChunkedRPCStats()
		if c1-c0 < 6 || f1 != f0 {
			t.Fatalf("chunked %d, fell back %d; want at least 6 and none", c1-c0, f1-f0)
		}
	})
}
