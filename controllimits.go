package pubsub

import (
	"fmt"
	"sync/atomic"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// The limits on a peer's control messages.
//
// Within one heartbeat a router reads a peer's IHAVEs up to MaxIHaveMessages RPCs and asks it for up
// to MaxIHaveLength ids, and it reads up to MaxIDontWantMessages of its IDONTWANT RPCs, each up to
// MaxIDontWantLength ids. It ignores the rest without telling the peer. ControlLimitStats counts what
// was ignored.
//
// The router counts every RPC with a control message toward MaxIHaveMessages, an IDONTWANT too. In a
// network that sends many IDONTWANTs a peer can reach the limit without having announced anything, and
// its next IHAVE is ignored. WithIHaveOnlyLimit counts only the RPCs that carry an IHAVE.

// controlLimits holds WithIHaveOnlyLimit and the counters of what was ignored at the limits.
type controlLimits struct {
	ihaveOnly bool

	ihaves, idontwants, idontwantIDs atomic.Int64
}

// ControlLimitStat counts what one node ignored of its peers' control messages because of a limit.
type ControlLimitStat struct {
	// IHaveRPCs counts the RPCs whose IHAVEs were ignored, at MaxIHaveMessages or at MaxIHaveLength.
	IHaveRPCs int64
	// IDontWantRPCs counts the RPCs whose IDONTWANTs were ignored at MaxIDontWantMessages, and
	// IDontWantIDs the ids left unread past MaxIDontWantLength in the others.
	IDontWantRPCs, IDontWantIDs int64
}

// WithIHaveOnlyLimit counts only the RPCs that carry an IHAVE toward MaxIHaveMessages.
func WithIHaveOnlyLimit() Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("an IHAVE-only limit requires a gossipsub router")
		}
		gs.limits.ihaveOnly = true
		return nil
	}
}

// IHaveLimit returns how many RPCs of a peer this node reads IHAVEs from in a heartbeat, and whether only
// the RPCs with an IHAVE count. ok is false for a router other than gossipsub's.
func (p *PubSub) IHaveLimit() (n int, ihaveOnly, ok bool) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok {
		return 0, false, false
	}
	return gs.params.MaxIHaveMessages, gs.limits.ihaveOnly, true
}

// ControlLimitStats returns what this node ignored at the limits. ok is false for a router other than
// gossipsub's.
func (p *PubSub) ControlLimitStats() (s ControlLimitStat, ok bool) {
	gs, ok := p.rt.(*GossipSubRouter)
	if !ok {
		return s, false
	}
	l := &gs.limits
	return ControlLimitStat{IHaveRPCs: l.ihaves.Load(), IDontWantRPCs: l.idontwants.Load(), IDontWantIDs: l.idontwantIDs.Load()}, true
}

// countsTowardIHaveLimit reports whether an RPC with ctl counts toward MaxIHaveMessages.
func (l *controlLimits) countsTowardIHaveLimit(ctl *pb.ControlMessage) bool {
	return !l.ihaveOnly || len(ctl.GetIhave()) > 0
}

// ihavesIgnored counts an RPC with ctl whose IHAVEs, if it has any, are ignored.
func (l *controlLimits) ihavesIgnored(ctl *pb.ControlMessage) {
	if len(ctl.GetIhave()) > 0 {
		l.ihaves.Add(1)
	}
}

// idontwantsTruncated counts the ids of idontwants past the first read ones.
func (l *controlLimits) idontwantsTruncated(idontwants []*pb.ControlIDontWant, read int) {
	n := -read
	for _, idontwant := range idontwants {
		n += len(idontwant.GetMessageIDs())
	}
	l.idontwantIDs.Add(int64(n))
}
