package pubsub

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	pool "github.com/libp2p/go-buffer-pool"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-msgio"
	"github.com/multiformats/go-varint"

	"google.golang.org/protobuf/proto"
)

// Streamed RPC reads, for simulations that run many nodes in one process. The stock reader takes an
// RPC's length and allocates a buffer for all of it, rounded up to a power of two, before its first
// byte arrives; on a slow link a multi-megabyte RPC holds that buffer for its whole transfer, on
// every connection that carries one. The streamed reader takes the same bytes from the stream in the
// same order and hands pubsub the same RPC when its last byte is in, but parses it as it arrives,
// one top-level field at a time: a connection holds at most the field being read, and a message's
// payload is read straight into its own exact-size buffer, interned when interning is on
// (intern.go). The bytes the stream's counting reader sees, the errors and what follows them
// (reset or close, and whether the RPC counts as whole or cut short) are the stock reader's.
// Malformed input differs in one way: a top-level or message field of the group wire type, which
// no pubsub message uses, is rejected as bogus where the stock reader would keep it as an unknown
// field.
//
// Under early interning (SetEarlyInterning) a payload need not get its own buffer at all: see data.
//
// Off by default; SetStreamedRPCRead turns it on for the whole process.

var (
	streamedRead, streamedCheck     atomic.Bool
	streamedChecked, streamedDiffer atomic.Int64
)

// SetStreamedRPCRead turns the streamed RPC reader on or off for every stream opened after it.
func SetStreamedRPCRead(on bool) { streamedRead.Store(on) }

// SetStreamedRPCCheck makes the streamed reader also keep each RPC's bytes and parse them the stock
// way (the control-size validator, then proto.Unmarshal), counting the RPCs where the two disagree:
// one accepts and the other refuses, or both accept and the RPCs differ. A check of the reader on
// real traffic; it holds every RPC whole again, so it saves no memory.
func SetStreamedRPCCheck(on bool) { streamedCheck.Store(on) }

// StreamedRPCCheck returns the RPCs checked and those where the two readers disagreed.
func StreamedRPCCheck() (checked, differ int64) { return streamedChecked.Load(), streamedDiffer.Load() }

// The protobuf wire format, as far as the reader needs it (encoding/binary's varints are protobuf's;
// the root package does not depend on protowire under Bazel).
type wireNum int32
type wireType int8

const (
	wireVarint  wireType = 0
	wireFixed64 wireType = 1
	wireBytes   wireType = 2
	wireFixed32 wireType = 5

	rpcPublishField wireNum = 2
	rpcPartialField wireNum = 10
	msgDataField    wireNum = 2
)

func appendTag(b []byte, num wireNum, typ wireType) []byte {
	return binary.AppendUvarint(b, uint64(num)<<3|uint64(typ&7))
}

var (
	errRPCMalformed    = errors.New("malformed rpc")
	errRPCControlLarge = errors.New("rpc control size exceeds max control message size")
)

// rpcLimit passes at most left bytes of the stream, and keeps the stream's first error.
type rpcLimit struct {
	src  io.Reader
	left int
	got  int
	err  error
	tee  []byte // the bytes passed, under SetStreamedRPCCheck
	keep bool
}

func (l *rpcLimit) Read(p []byte) (int, error) {
	if l.left <= 0 {
		return 0, io.EOF
	}
	if len(p) > l.left {
		p = p[:l.left]
	}
	n, err := l.src.Read(p)
	l.left -= n
	l.got += n
	if l.keep {
		l.tee = append(l.tee, p[:n]...)
	}
	if err != nil && l.err == nil {
		l.err = err
	}
	return n, err
}

var rpcBufReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 256) }}

// rpcParser reads one RPC's fields.
type rpcParser struct {
	lim *rpcLimit
	br  *bufio.Reader
}

func (p *rpcParser) consumed() int { return p.lim.got - p.br.Buffered() }

func (p *rpcParser) varint() (uint64, error) {
	v, err := binary.ReadUvarint(p.br)
	if err != nil {
		return 0, errRPCMalformed
	}
	return v, nil
}

// field reads a field's tag and, for a length-delimited one, its length. tagLen and hdr are the
// bytes they took as read (the tag; the tag and the length); n is the value's length, -1 for a
// varint, which is read with its value.
func (p *rpcParser) field(end int) (num wireNum, typ wireType, tagLen, hdr, n int, err error) {
	at := p.consumed()
	tag, err := p.varint()
	if err != nil {
		return 0, 0, 0, 0, 0, err
	}
	tagLen = p.consumed() - at
	if tag>>3 < 1 || tag>>3 > 1<<29-1 {
		return 0, 0, 0, 0, 0, errRPCMalformed // protowire's valid field numbers
	}
	num, typ = wireNum(tag>>3), wireType(tag&7)
	switch typ {
	case wireBytes:
		l, err := p.varint()
		if err != nil {
			return 0, 0, 0, 0, 0, err
		}
		if l > uint64(end-p.consumed()) {
			return 0, 0, 0, 0, 0, errRPCMalformed
		}
		n = int(l)
	case wireVarint:
		n = -1
	case wireFixed32:
		n = 4
	case wireFixed64:
		n = 8
	default:
		return 0, 0, 0, 0, 0, errRPCMalformed
	}
	hdr = p.consumed() - at
	if n > end-p.consumed() {
		return 0, 0, 0, 0, 0, errRPCMalformed
	}
	return num, typ, tagLen, hdr, n, nil
}

// merge reads the value of a field whose header was just read and merges the field into m.
func (p *rpcParser) merge(m proto.Message, num wireNum, typ wireType, n, end int) (int, error) {
	at := p.consumed()
	var raw []byte
	switch typ {
	case wireVarint:
		v, err := p.varint()
		if err != nil {
			return 0, err
		}
		if p.consumed() > end {
			return 0, errRPCMalformed
		}
		raw = binary.AppendUvarint(appendTag(nil, num, typ), v)
	default:
		head := appendTag(nil, num, typ)
		if typ == wireBytes {
			head = binary.AppendUvarint(head, uint64(n))
		}
		buf := pool.Get(len(head) + n)
		defer pool.Put(buf)
		copy(buf, head)
		if _, err := io.ReadFull(p.br, buf[len(head):]); err != nil {
			return 0, errRPCMalformed
		}
		raw = buf
	}
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(raw, m); err != nil {
		return 0, errRPCMalformed
	}
	return p.consumed() - at, nil
}

// message reads a publish field's message of n bytes; dataLen is the first data field's length as
// pb.ValidateRawRPCControlMessageSize counts it (its length prefix and its bytes).
func (p *rpcParser) message(n int) (*pb.Message, int, error) {
	m := new(pb.Message)
	end := p.consumed() + n
	dataLen, seen, shared := 0, false, false
	for p.consumed() < end {
		num, typ, tagLen, hdr, l, err := p.field(end)
		if err != nil {
			return nil, 0, err
		}
		if num == msgDataField && typ == wireBytes {
			if !seen {
				dataLen, seen = hdr-tagLen+l, true
			}
			d, sh, err := p.data(l)
			if err != nil {
				return nil, 0, err
			}
			m.Data, shared = d, sh // the last one, as proto.Unmarshal keeps
			continue
		}
		if _, err := p.merge(m, num, typ, l, end); err != nil {
			return nil, 0, err
		}
	}
	if p.consumed() != end {
		return nil, 0, errRPCMalformed
	}
	if !shared {
		m.Data = internAdopt(m.Data)
	}
	return m, dataLen, nil
}

// Early interning's reading.
const (
	earlyPiece   = 4096 // the bytes compared at a time, and the scratch buffer's size
	earlyMaxCand = 8    // the most canonical copies a payload is compared with
)

var earlyCnt struct {
	payloads, noCopy, multi, capped atomic.Int64
	matched, matchedBytes           atomic.Int64
	diverged, divergedFirst         atomic.Int64 // divergedFirst: the smallest offset + 1, 0 for none
	divergedAt                      [33]atomic.Int64
	now, nowBytes, max, maxBytes    atomic.Int64
}

// EarlyStat counts early interning's work since the process started.
type EarlyStat struct {
	Payloads int64 // payloads of internMin bytes or more looked up by their length and first bytes
	NoCopy   int64 // of those, with no canonical copy of that length and first bytes: read into their own buffer
	Multi    int64 // lookups that found more than one canonical copy
	Capped   int64 // lookups that found more than earlyMaxCand, of which only the first were compared

	Matched, MatchedBytes int64 // payloads that equalled a canonical copy to their last byte, and their bytes

	// Diverged payloads differed from every candidate: they got their own buffer at that point and were
	// read to their end. DivergedFirst is the smallest offset of the first byte that differed from the
	// first candidate still compared (-1 when none diverged), and DivergedAt[k] counts the offsets with k
	// significant bits (offset in [2^(k-1), 2^k)).
	Diverged, DivergedFirst int64
	DivergedAt              [33]int64

	// Now and NowBytes are the payloads being compared at this moment and their bytes: the buffers early
	// interning has not allocated. Max and MaxBytes are each one's largest value so far.
	Now, NowBytes, Max, MaxBytes int64
}

// EarlyStats returns early interning's counters.
func EarlyStats() EarlyStat {
	st := EarlyStat{
		Payloads: earlyCnt.payloads.Load(), NoCopy: earlyCnt.noCopy.Load(),
		Multi: earlyCnt.multi.Load(), Capped: earlyCnt.capped.Load(),
		Matched: earlyCnt.matched.Load(), MatchedBytes: earlyCnt.matchedBytes.Load(),
		Diverged: earlyCnt.diverged.Load(), DivergedFirst: earlyCnt.divergedFirst.Load() - 1,
		Now: earlyCnt.now.Load(), NowBytes: earlyCnt.nowBytes.Load(),
		Max: earlyCnt.max.Load(), MaxBytes: earlyCnt.maxBytes.Load(),
	}
	for i := range st.DivergedAt {
		st.DivergedAt[i] = earlyCnt.divergedAt[i].Load()
	}
	return st
}

func atomicMax(a *atomic.Int64, v int64) {
	for {
		old := a.Load()
		if v <= old || a.CompareAndSwap(old, v) {
			return
		}
	}
}

func earlyDiverged(off int) {
	earlyCnt.diverged.Add(1)
	earlyCnt.divergedAt[min(bits.Len(uint(off)), len(earlyCnt.divergedAt)-1)].Add(1)
	for {
		old := earlyCnt.divergedFirst.Load()
		if (old != 0 && int64(off)+1 >= old) || earlyCnt.divergedFirst.CompareAndSwap(old, int64(off)+1) {
			return
		}
	}
}

// data reads a message's payload of l bytes, and reports whether it is a canonical copy already.
//
// Without early interning, or for a payload under internMin bytes, it reads the payload into its own
// buffer, which the message's end interns. With early interning, it reads the payload's first
// earlyKeyLen(l) bytes and looks up the canonical copies of its length that begin with them. With none, it
// reads the payload into its own buffer as before. Otherwise it reads the rest earlyPiece bytes at a
// time into a pooled scratch buffer and keeps the candidates that equal each piece. A candidate left
// at the payload's end equals it, and is returned: no buffer of the payload's size was allocated. When
// a piece leaves none, the payload's own buffer is allocated, filled with the bytes read so far (the
// candidates' before that piece, then the piece) and read to its end, as before.
func (p *rpcParser) data(l int) ([]byte, bool, error) {
	if l < internMin || !earlyOn.Load() || !internOn.Load() {
		d := make([]byte, l)
		if _, err := io.ReadFull(p.br, d); err != nil {
			return nil, false, errRPCMalformed
		}
		return d, false, nil
	}
	var pre [earlyKey]byte
	kl := earlyKeyLen(l)
	if _, err := io.ReadFull(p.br, pre[:kl]); err != nil {
		return nil, false, errRPCMalformed
	}
	var arr [earlyMaxCand][]byte
	cands, capped := internCandidates(pre[:kl], l, arr[:0])
	earlyCnt.payloads.Add(1)
	if capped {
		earlyCnt.capped.Add(1)
	}
	if len(cands) > 1 {
		earlyCnt.multi.Add(1)
	}
	if len(cands) == 0 {
		earlyCnt.noCopy.Add(1)
		d := make([]byte, l)
		copy(d, pre[:kl])
		if _, err := io.ReadFull(p.br, d[kl:]); err != nil {
			return nil, false, errRPCMalformed
		}
		return d, false, nil
	}
	atomicMax(&earlyCnt.max, earlyCnt.now.Add(1))
	atomicMax(&earlyCnt.maxBytes, earlyCnt.nowBytes.Add(int64(l)))
	defer func() {
		earlyCnt.now.Add(-1)
		earlyCnt.nowBytes.Add(-int64(l))
	}()
	scratch := pool.Get(earlyPiece)
	defer pool.Put(scratch)
	for off := kl; off < l; {
		piece := scratch[:min(earlyPiece, l-off)]
		if _, err := io.ReadFull(p.br, piece); err != nil {
			return nil, false, errRPCMalformed
		}
		kept := cands[:0] // filtered in place: nothing is written over a candidate not yet read
		for _, c := range cands {
			if bytes.Equal(c[off:off+len(piece)], piece) {
				kept = append(kept, c)
			}
		}
		if len(kept) == 0 {
			c := cands[0] // untouched: nothing was kept
			i := 0
			for c[off+i] == piece[i] {
				i++
			}
			earlyDiverged(off + i)
			d := make([]byte, l)
			copy(d, c[:off])
			copy(d[off:], piece)
			if _, err := io.ReadFull(p.br, d[off+len(piece):]); err != nil {
				return nil, false, errRPCMalformed
			}
			return d, false, nil
		}
		cands = kept
		off += len(piece)
	}
	earlyCnt.matched.Add(1)
	earlyCnt.matchedBytes.Add(int64(l))
	return cands[0], true, nil
}

// readRPCBody reads an RPC of n bytes from src. A non-nil streamErr is the stream's error (the RPC
// was cut short); otherwise all n bytes were read, and err says whether they made an RPC.
func readRPCBody(src io.Reader, n, maxControl int) (rpc *RPC, streamErr, err error) {
	lim := &rpcLimit{src: src, left: n, keep: streamedCheck.Load()}
	br := rpcBufReaders.Get().(*bufio.Reader)
	br.Reset(lim)
	defer func() { br.Reset(nil); rpcBufReaders.Put(br) }()
	p := &rpcParser{lim: lim, br: br}
	rpc = new(RPC)
	control := 0
	err = func() error {
		for p.consumed() < n {
			at := p.consumed()
			num, typ, _, hdr, l, err := p.field(n)
			if err != nil {
				return err
			}
			if num == rpcPublishField && typ != wireBytes {
				return errRPCMalformed // the stock validator's dataFieldLength refuses it
			}
			if num == rpcPublishField {
				m, dataLen, err := p.message(l)
				if err != nil {
					return err
				}
				rpc.Publish = append(rpc.Publish, m)
				control += hdr + l - dataLen
			} else {
				if _, err := p.merge(&rpc.RPC, num, typ, l, n); err != nil {
					return err
				}
				if num != rpcPartialField {
					control += p.consumed() - at
				}
			}
			if control > maxControl {
				return fmt.Errorf("%w: %d > %d", errRPCControlLarge, control, maxControl)
			}
		}
		return nil
	}()
	if err != nil {
		// The stock reader holds the whole RPC before it looks inside: read what is left of it.
		_, _ = io.Copy(io.Discard, br)
	}
	if lim.left > 0 {
		// The stream ended or failed inside the RPC: io.ReadFull's errors, as the stock reader's.
		switch {
		case lim.err == io.EOF && lim.got == 0:
			return nil, io.EOF, nil
		case lim.err == io.EOF || lim.err == nil:
			return nil, io.ErrUnexpectedEOF, nil
		default:
			return nil, lim.err, nil
		}
	}
	if lim.keep {
		streamedChecked.Add(1)
		ref := new(pb.RPC)
		stock := pb.ValidateRawRPCControlMessageSize(lim.tee, maxControl)
		if stock == nil {
			stock = proto.Unmarshal(lim.tee, ref)
		}
		if (stock == nil) != (err == nil) || (err == nil && !proto.Equal(ref, &rpc.RPC)) {
			streamedDiffer.Add(1)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	return rpc, nil, nil
}

// readStreamed is handleNewStream's read loop with the streamed reader: the stock loop's steps and
// outcomes, msgio's length rules included.
func (p *PubSub) readStreamed(s network.Stream, cr io.Reader, peer peer.ID) {
	br := &rpcByteReader{r: cr}
	for {
		length, err := varint.ReadUvarint(br)
		start := time.Now()
		if err == nil && int(length) > p.maxMessageSize {
			err = msgio.ErrMsgTooLarge
		}
		if err != nil {
			if err != io.EOF {
				s.Reset()
				p.rpcLogger.Debug("error reading rpc", "from", s.Conn().RemotePeer(), "err", err)
			} else {
				s.Close()
			}
			return
		}
		if length == 0 {
			continue
		}
		rpc, streamErr, err := readRPCBody(cr, int(length), p.maxControlMessageSize)
		if streamErr != nil {
			if streamErr != io.EOF {
				s.Reset()
				p.rpcLogger.Debug("error reading rpc", "from", s.Conn().RemotePeer(), "err", streamErr)
			} else {
				s.Close()
			}
			return
		}
		if err != nil {
			s.Reset()
			if errors.Is(err, errRPCControlLarge) {
				p.rpcLogger.Warn("RPC's control message is too large. Disconnecting. If this is a mistake, you should increase `WithMaxControlMessageSize`", "peer", s.Conn().RemotePeer(), "err", err)
			} else {
				p.rpcLogger.Warn("bogus rpc from", "peer", s.Conn().RemotePeer(), "err", err)
			}
			return
		}

		timeToReceive := time.Since(start)
		p.rpcLogger.Debug("received", "peer", s.Conn().RemotePeer(), "duration_s", timeToReceive.Seconds(), "rpc", rpc)

		rpc.from = peer
		select {
		case p.incoming <- incomingUnion{
			kind: incomingKindRPC,
			rpc:  rpc,
		}:
		case <-p.ctx.Done():
			s.Reset()
			return
		}
	}
}

// rpcByteReader reads one byte at a time, as msgio's length reader does, so nothing past the
// length prefix leaves the stream before the body is read.
type rpcByteReader struct {
	r   io.Reader
	buf [1]byte
}

func (b *rpcByteReader) ReadByte() (byte, error) {
	if _, err := io.ReadFull(b.r, b.buf[:]); err != nil {
		return 0, err
	}
	return b.buf[0], nil
}
