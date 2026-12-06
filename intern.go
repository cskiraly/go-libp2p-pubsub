package pubsub

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"
)

// Payload interning, for simulations that run many nodes in one process. Every node that receives a
// message keeps its own copy of the payload, although the bytes are the same everywhere. With
// interning on, a received message's Data is replaced by one canonical copy per content in the
// process, shared by every node that holds it, and freed by the garbage collector when the last one
// lets go (the table holds it weakly). It changes no byte on any wire and no decision: only which
// backing array a message's Data points to.
//
// The contract is that nobody writes into a received message's Data. Every canonical copy is cut to
// its length (cap == len), so an append copies; a write in place would change the message at every
// node that holds it. InternVerify finds such writes after the fact: it rehashes every live
// canonical copy and compares it with the hash it was filed under.
//
// Off by default; SetPayloadInterning turns it on for the whole process.
//
// Early interning (SetEarlyInterning, with the streamed reader, rpcread.go) also files every
// canonical copy by its length and its first earlyKey bytes (all of them when it is shorter), so that
// a payload still arriving can be compared with the copies it may equal and need no buffer of its own
// when it equals one.

var internOn, earlyOn atomic.Bool

// SetPayloadInterning turns payload interning on or off for every PubSub in the process. Set it
// before any node starts: copies received while it is off stay private.
func SetPayloadInterning(on bool) { internOn.Store(on) }

// PayloadInterning reports whether payload interning is on.
func PayloadInterning() bool { return internOn.Load() }

// SetEarlyInterning turns early interning on or off for every PubSub in the process: the streamed
// reader compares each payload with the canonical copies of its length and first bytes while it
// arrives (rpcread.go). It needs payload interning and the streamed reader on. Set it before any node
// starts: canonical copies made while it is off are not filed by their first bytes.
func SetEarlyInterning(on bool) { earlyOn.Store(on) }

// EarlyInterning reports whether early interning is on.
func EarlyInterning() bool { return earlyOn.Load() }

// InternStat counts the table's work since the process started.
type InternStat struct {
	Hits, HitBytes    int64 // payloads replaced by a canonical copy, and their bytes
	Misses, MissBytes int64 // payloads that became the canonical copy of their content
	Live, LiveBytes   int64 // canonical copies still filed (freed ones leave at their cleanup)
	Collisions        int64 // a hash and length matched but the bytes did not
}

type internEntry struct {
	p weak.Pointer[byte]
	n int
}

type internShard struct {
	mu sync.Mutex
	m  map[uint64][]internEntry
}

const internShards = 256

var (
	internSeed = maphash.MakeSeed()
	internTab  [internShards]internShard
	internPre  [internShards]internShard // by internPrefixHash, under early interning
	internCnt  struct {
		hits, hitBytes, misses, missBytes, live, liveBytes, collisions atomic.Int64
	}
)

type internKey struct {
	h   uint64
	p   weak.Pointer[byte]
	n   int
	ph  uint64 // its internPre hash, when pre
	pre bool
}

// internMin is the smallest payload interned. Below it sharing saves next to nothing, and Go's tiny
// allocator packs objects under 16 B together, whose cleanups may never run (runtime.AddCleanup).
const internMin = 64

// earlyKey is how many first bytes of a payload early interning files and looks up its canonical
// copies by, beside the length. The chunks of one group in a chunked protocol share a header and
// differ after it: a SEACAST payload chunk's SSZ starts with 123 bytes common to its group (context,
// group key, descriptor) before the chunk's index, about 128 bytes once snappy-compressed. A key of
// internMin bytes would put every chunk of a group under one key, past earlyMaxCand candidates;
// 256 bytes reach past such a header into each chunk's own bytes.
const earlyKey = 256

// earlyKeyLen is the length of the key of a payload of n bytes.
func earlyKeyLen(n int) int { return min(n, earlyKey) }

// internAdopt returns the canonical copy of b's content. When there is none, b becomes it: b must
// be the caller's own fresh allocation, which nobody else references or writes.
func internAdopt(b []byte) []byte {
	if len(b) < internMin || !internOn.Load() {
		return b
	}
	h := maphash.Bytes(internSeed, b)
	sh := &internTab[h%internShards]
	sh.mu.Lock()
	list := sh.m[h]
	for _, e := range list {
		if e.n != len(b) {
			continue
		}
		ptr := e.p.Value()
		if ptr == nil {
			continue // freed; its cleanup removes the entry
		}
		c := unsafe.Slice(ptr, e.n)
		if bytes.Equal(c, b) {
			sh.mu.Unlock()
			internCnt.hits.Add(1)
			internCnt.hitBytes.Add(int64(len(b)))
			return c[:e.n:e.n]
		}
		internCnt.collisions.Add(1)
	}
	c := b[:len(b):len(b)]
	wp := weak.Make(&c[0])
	if sh.m == nil {
		sh.m = make(map[uint64][]internEntry)
	}
	sh.m[h] = append(list, internEntry{p: wp, n: len(c)})
	sh.mu.Unlock()
	k := internKey{h: h, p: wp, n: len(c)}
	if earlyOn.Load() {
		k.ph, k.pre = internPrefixHash(c[:earlyKeyLen(len(c))], len(c)), true
		internFile(&internPre[k.ph%internShards], k.ph, internEntry{p: wp, n: len(c)})
	}
	runtime.AddCleanup(&c[0], internForget, k)
	internCnt.misses.Add(1)
	internCnt.missBytes.Add(int64(len(c)))
	internCnt.live.Add(1)
	internCnt.liveBytes.Add(int64(len(c)))
	return c
}

func internFile(sh *internShard, h uint64, e internEntry) {
	sh.mu.Lock()
	if sh.m == nil {
		sh.m = make(map[uint64][]internEntry)
	}
	sh.m[h] = append(sh.m[h], e)
	sh.mu.Unlock()
}

// internPrefixHash is the key a canonical copy of n bytes whose first earlyKeyLen(n) bytes are pre is
// filed under for early interning.
func internPrefixHash(pre []byte, n int) uint64 {
	var h maphash.Hash
	h.SetSeed(internSeed)
	_, _ = h.Write(pre)
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(n))
	_, _ = h.Write(b[:])
	return h.Sum64()
}

// internCandidates appends to out, up to its capacity, the live canonical copies of n bytes whose
// first earlyKeyLen(n) bytes are pre, and reports whether it left any out for want of room. Each copy it
// returns stays alive while the caller holds it.
func internCandidates(pre []byte, n int, out [][]byte) ([][]byte, bool) {
	h := internPrefixHash(pre, n)
	sh := &internPre[h%internShards]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	for _, e := range sh.m[h] {
		if e.n != n {
			continue
		}
		ptr := e.p.Value()
		if ptr == nil {
			continue // freed; its cleanup removes the entry
		}
		c := unsafe.Slice(ptr, e.n)
		if !bytes.Equal(c[:len(pre)], pre) {
			continue
		}
		if len(out) == cap(out) {
			return out, true
		}
		out = append(out, c[:e.n:e.n])
	}
	return out, false
}

// internForget removes a freed canonical copy's entries.
func internForget(k internKey) {
	internUnfile(&internTab[k.h%internShards], k.h, k.p)
	if k.pre {
		internUnfile(&internPre[k.ph%internShards], k.ph, k.p)
	}
	internCnt.live.Add(-1)
	internCnt.liveBytes.Add(-int64(k.n))
}

func internUnfile(sh *internShard, h uint64, p weak.Pointer[byte]) {
	sh.mu.Lock()
	list := sh.m[h]
	for i, e := range list {
		if e.p == p {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(sh.m, h)
	} else {
		sh.m[h] = list
	}
	sh.mu.Unlock()
}

// InternStats returns the table's counters.
func InternStats() InternStat {
	return InternStat{
		Hits: internCnt.hits.Load(), HitBytes: internCnt.hitBytes.Load(),
		Misses: internCnt.misses.Load(), MissBytes: internCnt.missBytes.Load(),
		Live: internCnt.live.Load(), LiveBytes: internCnt.liveBytes.Load(),
		Collisions: internCnt.collisions.Load(),
	}
}

// InternVerify rehashes every live canonical copy and returns how many it checked and how many no
// longer match the hash they were filed under: each of those was written in place after it was
// shared, which breaks interning's contract.
func InternVerify() (checked, changed int) {
	for i := range internTab {
		sh := &internTab[i]
		sh.mu.Lock()
		for h, list := range sh.m {
			for _, e := range list {
				ptr := e.p.Value()
				if ptr == nil {
					continue
				}
				checked++
				if maphash.Bytes(internSeed, unsafe.Slice(ptr, e.n)) != h {
					changed++
				}
			}
		}
		sh.mu.Unlock()
	}
	return checked, changed
}
