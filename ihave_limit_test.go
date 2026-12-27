package pubsub

import (
	"context"
	"testing"
	"time"
)

// Only the RPCs with an IHAVE count towards MaxIHaveMessages.
func TestIHaveLimitIgnoresOtherControlMessages(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 1)

		for range 2 * GossipSubMaxIHaveMessages {
			peers[0].dontWant("another")
		}
		for i := range GossipSubMaxIHaveMessages + 1 {
			peers[0].announce(string(rune('a' + i)))
		}
		time.Sleep(20 * time.Millisecond)

		for i := range GossipSubMaxIHaveMessages {
			if len(peers[0].requests(string(rune('a'+i)))) != 1 {
				t.Errorf("expected a request after IHAVE number %d", i+1)
			}
		}
		if len(peers[0].requests(string(rune('a'+GossipSubMaxIHaveMessages)))) != 0 {
			t.Errorf("expected the router to ignore IHAVE number %d", GossipSubMaxIHaveMessages+1)
		}
	})
}
