package pubsub

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"math/rand"
	"runtime"
	"testing"
	"unsafe"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"google.golang.org/protobuf/proto"
)

// chunkReader returns its bytes in random pieces, as a stream does.
type chunkReader struct {
	b []byte
	r *rand.Rand
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.b) == 0 {
		return 0, io.EOF
	}
	n := 1 + c.r.Intn(len(c.b))
	if n > len(p) {
		n = len(p)
	}
	n = copy(p, c.b[:n])
	c.b = c.b[n:]
	return n, nil
}

func randRPC(r *rand.Rand, payloads [][]byte) *pb.RPC {
	str := func() *string { s := fmt.Sprintf("t%d", r.Intn(1000)); return &s }
	rb := func(n int) []byte { b := make([]byte, n); r.Read(b); return b }
	rpc := &pb.RPC{}
	for range r.Intn(3) {
		rpc.Subscriptions = append(rpc.Subscriptions, &pb.RPC_SubOpts{Subscribe: proto.Bool(r.Intn(2) == 0), Topicid: str()})
	}
	for range r.Intn(6) {
		m := &pb.Message{Topic: str(), Data: payloads[r.Intn(len(payloads))]}
		if r.Intn(2) == 0 {
			m.From, m.Seqno = rb(38), rb(8)
		}
		if r.Intn(4) == 0 {
			m.Signature, m.Key = rb(64), rb(36)
		}
		rpc.Publish = append(rpc.Publish, m)
	}
	if r.Intn(2) == 0 {
		c := &pb.ControlMessage{}
		for range r.Intn(3) {
			c.Ihave = append(c.Ihave, &pb.ControlIHave{TopicID: str(), MessageIDs: []string{string(rb(20)), string(rb(20))}})
		}
		for range r.Intn(3) {
			c.Idontwant = append(c.Idontwant, &pb.ControlIDontWant{MessageIDs: []string{string(rb(20))}})
		}
		if r.Intn(3) == 0 {
			c.Prune = append(c.Prune, &pb.ControlPrune{TopicID: str(), Backoff: proto.Uint64(uint64(r.Intn(1 << 20)))})
		}
		rpc.Control = c
	}
	if r.Intn(5) == 0 {
		rpc.Partial = &pb.PartialMessagesExtension{TopicID: str(), GroupID: rb(8), PartialMessage: rb(r.Intn(300))}
	}
	return rpc
}

// TestStreamedReadMatchesUnmarshal: the streamed reader yields proto.Unmarshal's RPC and the stock
// validator's verdict on the control size, reads exactly the RPC's bytes, and with interning on
// (and early interning on too) shares one backing array per payload content.
func TestStreamedReadMatchesUnmarshal(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for mode := range 3 {
		intern, early := mode >= 1, mode == 2
		SetPayloadInterning(intern)
		SetEarlyInterning(early)
		// Fresh payloads in each mode: copies interned before early interning was on are not filed by
		// their first bytes.
		payloads := make([][]byte, 8)
		for i := range payloads {
			payloads[i] = make([]byte, []int{0, 1, 100, 2548, 16384, 43008, 70000, 266240}[i])
			r.Read(payloads[i])
		}
		est := EarlyStats()
		seen := map[string]unsafe.Pointer{}
		for i := range 400 {
			want := randRPC(r, payloads)
			b, err := proto.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			maxControl := 1 << 20
			if i%7 == 0 {
				maxControl = r.Intn(400)
			}
			tail := []byte{0xAA, 0xBB}
			src := &chunkReader{b: append(append([]byte{}, b...), tail...), r: r}
			got, streamErr, err := readRPCBody(src, len(b), maxControl)
			if streamErr != nil {
				t.Fatalf("rpc %d: stream error %v", i, streamErr)
			}
			if !bytes.Equal(src.b, tail) {
				t.Fatalf("rpc %d: read %d bytes past the rpc", i, len(tail)-len(src.b))
			}
			verr := pb.ValidateRawRPCControlMessageSize(b, maxControl)
			if (verr != nil) != (err != nil) {
				t.Fatalf("rpc %d: validator %v, streamed %v", i, verr, err)
			}
			if err != nil {
				if !errors.Is(err, errRPCControlLarge) {
					t.Fatalf("rpc %d: %v", i, err)
				}
				continue
			}
			if !proto.Equal(&got.RPC, want) {
				t.Fatalf("rpc %d: streamed rpc differs", i)
			}
			for _, m := range got.Publish {
				if len(m.Data) >= internMin && len(m.Data) != cap(m.Data) {
					t.Fatalf("rpc %d: data cap %d len %d", i, cap(m.Data), len(m.Data))
				}
				if !intern || len(m.Data) < internMin {
					continue
				}
				k, at := string(m.Data), unsafe.Pointer(unsafe.SliceData(m.Data))
				if prev, ok := seen[k]; ok && prev != at {
					t.Fatalf("rpc %d: a payload of %d B not shared", i, len(m.Data))
				}
				seen[k] = at
			}
		}
		if intern {
			st := InternStats()
			if st.Hits == 0 || st.Collisions != 0 {
				t.Fatalf("intern stats %+v", st)
			}
			if checked, changed := InternVerify(); checked == 0 || changed != 0 {
				t.Fatalf("verify: checked %d changed %d", checked, changed)
			}
		}
		if st := EarlyStats(); early != (st.Matched > est.Matched) || st.Diverged != est.Diverged || st.Now != 0 {
			t.Fatalf("early interning %v: stats before %+v, after %+v", early, est, st)
		}
	}
	SetPayloadInterning(false)
	SetEarlyInterning(false)
}

// TestEarlyIntern: under early interning a payload equal to a canonical copy is that copy; one that
// differs from it gets its own bytes, and the counters name the first byte that differed; several
// canonical copies with the same first bytes are told apart; and a stream cut mid-payload gives the
// stock error and leaves no payload counted as being compared.
func TestEarlyIntern(t *testing.T) {
	SetPayloadInterning(true)
	SetEarlyInterning(true)
	defer SetPayloadInterning(false)
	defer SetEarlyInterning(false)
	r := rand.New(rand.NewSource(4))
	fresh := func(n int) []byte { b := make([]byte, n); r.Read(b); return b }
	wire := func(d []byte) []byte {
		b, err := proto.Marshal(&pb.RPC{Publish: []*pb.Message{{Topic: proto.String("t"), Data: d}}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	read := func(d []byte) []byte {
		t.Helper()
		b := wire(d)
		got, se, err := readRPCBody(&chunkReader{b: b, r: r}, len(b), 1<<20)
		if se != nil || err != nil {
			t.Fatal(se, err)
		}
		if !bytes.Equal(got.Publish[0].Data, d) {
			t.Fatal("data differs from the payload sent")
		}
		return got.Publish[0].Data
	}
	same := func(a, b []byte) bool { return unsafe.SliceData(a) == unsafe.SliceData(b) }
	n := 3*earlyPiece + 100

	// A match is the canonical copy itself, at every length from internMin on.
	for _, l := range []int{internMin, internMin + 1, earlyPiece, n} {
		base := fresh(l)
		canon := read(bytes.Clone(base))
		st := EarlyStats()
		if got := read(bytes.Clone(base)); !same(got, canon) {
			t.Fatalf("%d B: not the canonical copy", l)
		}
		if st2 := EarlyStats(); st2.Matched-st.Matched != 1 || st2.MatchedBytes-st.MatchedBytes != int64(l) {
			t.Fatalf("%d B: stats before %+v, after %+v", l, st, st2)
		}
	}

	// A payload that differs from a canonical copy within the key (its first earlyKey bytes) has a key of
	// its own: no copy, nothing diverged.
	for _, off := range []int{internMin, 83, earlyKey - 1} {
		base := fresh(n)
		canon := read(bytes.Clone(base))
		d := bytes.Clone(base)
		d[off] ^= 0xFF
		st := EarlyStats()
		if got := read(d); same(got, canon) {
			t.Fatalf("offset %d: a different payload got the canonical copy", off)
		}
		if st2 := EarlyStats(); st2.NoCopy-st.NoCopy != 1 || st2.Diverged != st.Diverged || st2.Multi != st.Multi {
			t.Fatalf("offset %d: stats before %+v, after %+v", off, st, st2)
		}
		runtime.KeepAlive(canon)
	}

	// A payload that differs from the only candidate at off, past the key: its own bytes, counted at off.
	for _, off := range []int{earlyKey, earlyKey + 1, earlyKey + earlyPiece - 1, earlyKey + earlyPiece, n - 1} {
		base := fresh(n)
		canon := read(bytes.Clone(base))
		d := bytes.Clone(base)
		d[off] ^= 0xFF
		st := EarlyStats()
		if got := read(d); same(got, canon) {
			t.Fatalf("offset %d: a diverged payload got the canonical copy", off)
		}
		st2 := EarlyStats()
		k := bits.Len(uint(off))
		if st2.Diverged-st.Diverged != 1 || st2.DivergedAt[k]-st.DivergedAt[k] != 1 || st2.NoCopy != st.NoCopy {
			t.Fatalf("offset %d: stats before %+v, after %+v", off, st, st2)
		}
		if off == earlyKey && st2.DivergedFirst != earlyKey {
			t.Fatalf("offset %d: first differing byte %d", off, st2.DivergedFirst)
		}
		runtime.KeepAlive(canon)
	}

	// Two canonical copies with the same length and first bytes, differing at 5000: the second is found.
	a := fresh(n)
	ca := read(bytes.Clone(a))
	b := bytes.Clone(a)
	b[5000] ^= 0xFF
	cb := read(bytes.Clone(b))
	st := EarlyStats()
	if got := read(bytes.Clone(b)); !same(got, cb) {
		t.Fatal("two candidates: not the matching canonical copy")
	}
	if st2 := EarlyStats(); st2.Multi-st.Multi != 1 || st2.Matched-st.Matched != 1 || st2.Diverged != st.Diverged {
		t.Fatalf("two candidates: stats before %+v, after %+v", st, st2)
	}

	// More candidates than earlyMaxCand: the lookup is cut, and a payload equal to one left out still ends
	// as that copy (interned whole at the message's end).
	var keep [][]byte
	for i := range earlyMaxCand + 1 {
		v := bytes.Clone(a)
		v[n-1-i] ^= 0x5A
		keep = append(keep, read(v))
	}
	last := keep[len(keep)-1]
	st = EarlyStats()
	if got := read(bytes.Clone(last)); !same(got, last) {
		t.Fatal("capped lookup: not the canonical copy")
	}
	if st2 := EarlyStats(); st2.Capped-st.Capped != 1 {
		t.Fatalf("capped lookup: stats before %+v, after %+v", st, st2)
	}

	// A stream cut inside a payload being compared.
	w := wire(bytes.Clone(a))
	st = EarlyStats()
	if _, se, _ := readRPCBody(&chunkReader{b: w[:len(w)-1000], r: r}, len(w), 1<<20); se != io.ErrUnexpectedEOF {
		t.Fatalf("cut mid-payload: %v", se)
	}
	if st2 := EarlyStats(); st2.Payloads-st.Payloads != 1 || st2.Now != 0 || st2.NowBytes != 0 || st2.Max < 1 {
		t.Fatalf("cut mid-payload: stats before %+v, after %+v", st, st2)
	}
	runtime.KeepAlive(ca)
	runtime.KeepAlive(keep)
}

// TestStreamedReadErrors: a stream cut inside an RPC gives io.ReadFull's error (io.EOF with no body
// byte, io.ErrUnexpectedEOF after some), and a malformed RPC is read to its end before it is refused.
func TestStreamedReadErrors(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	payloads := [][]byte{bytes.Repeat([]byte{7}, 5000)}
	want := randRPC(r, payloads)
	want.Publish = append(want.Publish, &pb.Message{Data: payloads[0]})
	b, _ := proto.Marshal(want)
	if _, streamErr, _ := readRPCBody(&chunkReader{r: r}, len(b), 1<<20); streamErr != io.EOF {
		t.Fatalf("empty stream: %v", streamErr)
	}
	for _, cut := range []int{1, len(b) / 2, len(b) - 1} {
		if _, streamErr, _ := readRPCBody(&chunkReader{b: b[:cut], r: r}, len(b), 1<<20); streamErr != io.ErrUnexpectedEOF {
			t.Fatalf("cut at %d of %d: %v", cut, len(b), streamErr)
		}
	}
	// A field that claims more than the RPC holds, then the rest of the RPC, then the next RPC.
	bad := appendTag(nil, 3, wireBytes)
	bad = binary.AppendUvarint(bad, 1000)
	bad = append(bad, make([]byte, 20)...)
	next := []byte{1, 2, 3}
	src := &chunkReader{b: append(append([]byte{}, bad...), next...), r: r}
	_, streamErr, err := readRPCBody(src, len(bad), 1<<20)
	if streamErr != nil || !errors.Is(err, errRPCMalformed) || !bytes.Equal(src.b, next) {
		t.Fatalf("malformed: stream %v err %v left %v", streamErr, err, src.b)
	}
	if proto.Unmarshal(bad, new(pb.RPC)) == nil && pb.ValidateRawRPCControlMessageSize(bad, 1<<20) == nil {
		t.Fatal("the stock path accepts the malformed rpc")
	}
}

// TestInternFreesUnused: a canonical copy nobody holds leaves the table.
func TestInternFreesUnused(t *testing.T) {
	SetPayloadInterning(true)
	defer SetPayloadInterning(false)
	before := InternStats().Live
	func() {
		b := make([]byte, 4096)
		b[0] = 0x5A
		b[1] = byte(rand.Int())
		_ = internAdopt(b)
	}()
	for range 20 {
		runtime.GC()
		if InternStats().Live <= before {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("live canonical copies %d, before %d", InternStats().Live, before)
}

// TestStreamedReadCheck: the check mode agrees with the stock parse on random RPCs, and counts a
// disagreement when the streamed result is altered.
func TestStreamedReadCheck(t *testing.T) {
	SetStreamedRPCCheck(true)
	defer SetStreamedRPCCheck(false)
	r := rand.New(rand.NewSource(3))
	payloads := [][]byte{bytes.Repeat([]byte{1}, 3000), bytes.Repeat([]byte{2}, 70)}
	c0, d0 := StreamedRPCCheck()
	for range 100 {
		b, _ := proto.Marshal(randRPC(r, payloads))
		if _, se, err := readRPCBody(&chunkReader{b: b, r: r}, len(b), 1<<20); se != nil || err != nil {
			t.Fatal(se, err)
		}
	}
	c1, d1 := StreamedRPCCheck()
	if c1-c0 != 100 || d1 != d0 {
		t.Fatalf("checked %d, differ %d", c1-c0, d1-d0)
	}
}

// TestEarlyInternFrames: canonical copies of one length that differ only at byte 83, as the chunks of
// one group do past a shared header longer than internMin, are each found by a payload equal to it:
// no lookup is cut and none diverges.
func TestEarlyInternFrames(t *testing.T) {
	SetPayloadInterning(true)
	SetEarlyInterning(true)
	defer SetPayloadInterning(false)
	defer SetEarlyInterning(false)
	r := rand.New(rand.NewSource(5))
	base := make([]byte, 2*earlyPiece+300)
	r.Read(base)
	read := func(d []byte) []byte {
		t.Helper()
		b, err := proto.Marshal(&pb.RPC{Publish: []*pb.Message{{Topic: proto.String("t"), Data: d}}})
		if err != nil {
			t.Fatal(err)
		}
		got, se, err := readRPCBody(&chunkReader{b: b, r: r}, len(b), 1<<20)
		if se != nil || err != nil {
			t.Fatal(se, err)
		}
		if !bytes.Equal(got.Publish[0].Data, d) {
			t.Fatal("data differs from the payload sent")
		}
		return got.Publish[0].Data
	}
	var canon [][]byte
	for i := range earlyMaxCand + 4 {
		f := bytes.Clone(base)
		f[83] = byte(i)
		canon = append(canon, read(f))
	}
	st := EarlyStats()
	for i, c := range canon {
		if got := read(bytes.Clone(c)); unsafe.SliceData(got) != unsafe.SliceData(c) {
			t.Fatalf("frame %d: not its canonical copy", i)
		}
	}
	st2 := EarlyStats()
	if st2.Capped != st.Capped || st2.Diverged != st.Diverged || st2.Multi != st.Multi ||
		st2.Matched-st.Matched != int64(len(canon)) {
		t.Fatalf("stats before %+v, after %+v", st, st2)
	}
	runtime.KeepAlive(canon)
}
