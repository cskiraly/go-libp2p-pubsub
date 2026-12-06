package pubsub

import (
	"encoding/binary"
	"io"
	"sync/atomic"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	pool "github.com/libp2p/go-buffer-pool"
	"github.com/multiformats/go-varint"

	"google.golang.org/protobuf/proto"
)

// Chunked RPC writes, for simulations that run many nodes in one process. The stock sender
// marshals each RPC whole into a pooled buffer, rounded up to a power of two, and holds it for the
// whole Write, which on QUIC lasts until the stream has sent every byte; a large answer to IWANTs
// holds several megabytes on every connection that carries one. The chunked sender writes the same
// bytes to the stream in the same order. An RPC of at most chunkSize bytes, length prefix included,
// goes in one Write as before, from a buffer of its exact size. A larger one goes in Writes of at
// most chunkSize bytes, from one reused buffer, each marshalled just before it is written: its
// subscriptions and publish messages one at a time, then everything else (control, extensions,
// unknown fields) as one part. A part larger than chunkSize is written alone from a buffer of its
// own exact size.
//
// On the wire the only change is in packets: QUIC sends the tail of each Write in a packet of its
// own, so a chunked RPC takes about one more part-filled packet per chunk.
//
// Off by default; SetChunkedRPCWrite turns it on for the whole process.

const chunkSize = 512 << 10

var (
	chunkedWrite                 atomic.Bool
	chunkedRPCs, chunkedFallback atomic.Int64
)

// SetChunkedRPCWrite turns chunked RPC writes on or off for every RPC written after it.
func SetChunkedRPCWrite(on bool) { chunkedWrite.Store(on) }

// ChunkedRPCWrite reports whether chunked RPC writes are on.
func ChunkedRPCWrite() bool { return chunkedWrite.Load() }

// ChunkedRPCStats returns the RPCs written in chunks, and those that were larger than chunkSize
// but written whole because their parts did not add up to the RPC (a field this file does not
// know of: see rpcRest).
func ChunkedRPCStats() (chunked, fallback int64) {
	return chunkedRPCs.Load(), chunkedFallback.Load()
}

// rpcRest returns the fields of r after publish (field 2), sharing r's messages: control, the
// extensions and the unknown fields. The marshal of r is the marshal of its subscriptions, then
// of its publish messages, then of rpcRest(r): protobuf-go writes known fields in field-number
// order and unknown fields last.
func rpcRest(r *pb.RPC) *pb.RPC {
	rest := &pb.RPC{Control: r.Control, Partial: r.Partial, TestExtension: r.TestExtension}
	if u := r.ProtoReflect().GetUnknown(); len(u) > 0 {
		rest.ProtoReflect().SetUnknown(u)
	}
	return rest
}

// writeRPCChunked writes r, whose marshal is size bytes, to w with its varint length prefix, as
// the package comment above describes. It returns the bytes written.
func writeRPCChunked(w io.Writer, r *pb.RPC, size uint64) (int, error) {
	pre := varint.UvarintSize(size)
	total := pre + int(size)
	if total <= chunkSize {
		return writeRPCWhole(w, r, size)
	}

	// The parts, sized first: one subscription or publish message at a time in a reused wrapper,
	// then the rest. If they do not add up to size, an RPC field is missing from rpcRest: write
	// the RPC whole, as the stock sender does.
	one := &pb.RPC{}
	rest := rpcRest(r)
	sum := proto.Size(rest)
	for _, s := range r.Subscriptions {
		one.Subscriptions = []*pb.RPC_SubOpts{s}
		sum += proto.Size(one)
	}
	one.Subscriptions = nil
	for _, m := range r.Publish {
		one.Publish = []*pb.Message{m}
		sum += proto.Size(one)
	}
	one.Publish = nil
	if sum != int(size) {
		chunkedFallback.Add(1)
		return writeRPCWhole(w, r, size)
	}
	chunkedRPCs.Add(1)

	buf := pool.Get(chunkSize)
	defer pool.Put(buf)
	cur := buf[:binary.PutUvarint(buf, size)]
	written := 0
	flush := func() error {
		if len(cur) == 0 {
			return nil
		}
		n, err := w.Write(cur)
		written += n
		cur = buf[:0]
		return err
	}
	part := func(m *pb.RPC) error {
		ps := proto.Size(m)
		if len(cur)+ps > chunkSize {
			if err := flush(); err != nil {
				return err
			}
		}
		if ps > chunkSize {
			b, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 0, ps), m)
			if err != nil {
				return err
			}
			n, err := w.Write(b)
			written += n
			return err
		}
		var err error
		cur, err = proto.MarshalOptions{}.MarshalAppend(cur, m)
		return err
	}
	for _, s := range r.Subscriptions {
		one.Subscriptions = []*pb.RPC_SubOpts{s}
		if err := part(one); err != nil {
			return written, err
		}
	}
	one.Subscriptions = nil
	for _, m := range r.Publish {
		one.Publish = []*pb.Message{m}
		if err := part(one); err != nil {
			return written, err
		}
	}
	one.Publish = nil
	if err := part(rest); err != nil {
		return written, err
	}
	return written, flush()
}

// writeRPCWhole writes r with its length prefix in one Write, from a buffer of its exact size.
func writeRPCWhole(w io.Writer, r *pb.RPC, size uint64) (int, error) {
	pre := varint.UvarintSize(size)
	buf := make([]byte, pre, pre+int(size))
	binary.PutUvarint(buf, size)
	out, err := proto.MarshalOptions{}.MarshalAppend(buf, r)
	if err != nil {
		return 0, err
	}
	return w.Write(out)
}
