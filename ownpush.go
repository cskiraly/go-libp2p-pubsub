package pubsub

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// OwnPushAhead is what a node owes its peers when it publishes a message of its own: the answers to
// IWANTs that wait in its queues, and those that are being written. They share the uplink with the
// pushes of the message. Waiting and Writing count messages, and the byte counts are their encoded
// sizes.
type OwnPushAhead struct {
	Topic                      string
	Size                       int
	Waiting, Writing           int
	WaitingBytes, WritingBytes int
}

// WithOwnPushTrace calls hook, on the router's event loop, with what the node owes each time it
// publishes. A batch is reported once, with the topic and the size of its first message.
func WithOwnPushTrace(hook func(OwnPushAhead)) Option {
	return func(ps *PubSub) error {
		gs, ok := ps.rt.(*GossipSubRouter)
		if !ok {
			return fmt.Errorf("an own-push trace requires a gossipsub router")
		}
		gs.ownPushTrace = hook
		return nil
	}
}

// traceOwnPush reports what the node owes as it publishes msg.
func (gs *GossipSubRouter) traceOwnPush(msg *Message) {
	if gs.ownPushTrace == nil || msg.ReceivedFrom != gs.p.host.ID() {
		return
	}
	a := OwnPushAhead{Topic: msg.GetTopic(), Size: len(msg.GetData())}
	for _, q := range gs.p.peers {
		q.addOwed(&a)
	}
	gs.ownPushTrace(a)
}

// addOwed adds the answers that wait in the queue, and those being written, to a.
func (q *rpcQueue) addOwed(a *OwnPushAhead) {
	q.queueMu.Lock()
	defer q.queueMu.Unlock()
	if q.writing != nil && q.writing.answer {
		a.Writing += len(q.writing.Publish)
		a.WritingBytes += messageBytes(q.writing.Publish)
	}
	for _, rpc := range q.queue.normal {
		if rpc.answer {
			a.Waiting += len(rpc.Publish)
			a.WaitingBytes += messageBytes(rpc.Publish)
		}
	}
}

func messageBytes(msgs []*pb.Message) (n int) {
	for _, m := range msgs {
		n += proto.Size(m)
	}
	return n
}
