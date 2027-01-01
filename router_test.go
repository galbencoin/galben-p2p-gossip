// Topics, authorization and publication with real hosts.

package gossip

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/p2p"
	"galben.org/node/internal/transaction"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
)

type testRouter struct {
	Topics
	id      peer.ID
	blocked atomic.Bool
}

func routerNetwork(t *testing.T) (context.Context, mocknet.Mocknet) {
	t.Helper()
	net := mocknet.New()
	t.Cleanup(func() { net.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx, net
}

func openRouter(t *testing.T, net mocknet.Mocknet, chain byte, validate Validate, logger *slog.Logger) *testRouter {
	t.Helper()
	h, err := net.GenPeer()
	if err != nil {
		t.Fatal(err)
	}
	r := &testRouter{id: h.ID()}
	ctx, cancel := context.WithCancel(context.Background())
	var reports atomic.Int32
	allowed := func(peer.ID) bool { return !r.blocked.Load() }
	report := func(byte, error) { reports.Add(1) }
	r.Topics, err = OpenWithLogger(ctx, h, [32]byte{chain}, allowed, validate, report, logger)
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { r.Wait(); close(done) }()
		select {
		case <-done:
			if reports.Load() != 0 {
				t.Errorf("unexpected subscription reports: %d", reports.Load())
			}
		case <-time.After(3 * time.Second):
			t.Error("consumers did not stop after cancellation")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.Tx == nil || r.Block == nil || r.Tx.String() == r.Block.String() {
		t.Fatal("missing or identical topics")
	}
	return r
}

func connectRouters(t *testing.T, ctx context.Context, net mocknet.Mocknet, a, b *testRouter) {
	t.Helper()
	// Wait for subscription announcements in both directions before publishing.
	var events []*pubsub.TopicEventHandler
	for _, topic := range []*pubsub.Topic{a.Tx, a.Block, b.Tx, b.Block} {
		handler, err := topic.EventHandler()
		if err != nil {
			t.Fatal(err)
		}
		defer handler.Cancel()
		events = append(events, handler)
	}
	if _, err := net.LinkPeers(a.id, b.id); err != nil {
		t.Fatal(err)
	}
	if _, err := net.ConnectPeers(a.id, b.id); err != nil {
		t.Fatal(err)
	}
	if a.Tx.String() != b.Tx.String() {
		return
	}
	for i, handler := range events {
		want := b.id
		if i >= 2 {
			want = a.id
		}
		for {
			event, err := handler.NextPeerEvent(ctx)
			if err != nil {
				t.Fatalf("waiting for subscription from %s: %v", want, err)
			}
			if event.Type == pubsub.PeerJoin && event.Peer == want {
				break
			}
		}
	}
}

func observeTopic(t *testing.T, topic *pubsub.Topic) *pubsub.Subscription {
	t.Helper()
	sub, err := topic.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Cancel)
	return sub
}

func expectDelivery(t *testing.T, ctx context.Context, sub *pubsub.Subscription, from peer.ID, raw []byte) {
	t.Helper()
	m, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if m.ReceivedFrom != from || !bytes.Equal(m.Data, raw) {
		t.Fatalf("unexpected delivery from %s (%d bytes)", m.ReceivedFrom, len(m.Data))
	}
}

type diagnosticSink chan []byte

func (s diagnosticSink) Write(data []byte) (int, error) {
	select {
	case s <- bytes.Clone(data):
	default:
	}
	return len(data), nil
}

func TestRouterTopics(t *testing.T) {
	ctx, net := routerNetwork(t)
	logs := make(diagnosticSink, 1)
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var local atomic.Int32
	sender := openRouter(t, net, 1, func(context.Context, peer.ID, byte, []byte) bool { local.Add(1); return false }, logger)
	type event struct {
		id   peer.ID
		kind byte
		data []byte
	}
	calls := make(chan event, 8)
	receiver := openRouter(t, net, 1, func(c context.Context, id peer.ID, k byte, b []byte) bool {
		select {
		case calls <- event{id, k, bytes.Clone(b)}:
			return true
		case <-c.Done():
			return false
		}
	}, nil)
	connectRouters(t, ctx, net, sender, receiver)
	for _, test := range []struct {
		kind          byte
		send, receive *pubsub.Topic
		low, high     int
	}{
		{p2p.MessageTx, sender.Tx, receiver.Tx, transaction.GenesisWithdrawalSize, transaction.BatchTransferBaseSize + transaction.MaxRecipientsPerTransaction*transaction.RecipientSize},
		{p2p.MessageCompactBlock, sender.Block, receiver.Block, p2p.CompactBlockPrefixSize + 16, p2p.MaxGossipPayloadSize},
	} {
		sub := observeTopic(t, test.receive)
		for _, size := range []int{test.low, test.high, test.low - 1, test.high + 1} {
			raw := make([]byte, size)
			raw[0] = test.kind
			err := Publish(ctx, test.send, raw)
			if size < test.low || size > test.high {
				var invalid pubsub.ValidationError
				if !errors.As(err, &invalid) || invalid.Reason != pubsub.RejectValidationIgnored {
					t.Fatalf("kind %d size %d: %v", test.kind, size, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			expectDelivery(t, ctx, sub, sender.id, raw)
			select {
			case call := <-calls:
				if call.id != sender.id || call.kind != test.kind || !bytes.Equal(call.data, raw) {
					t.Fatal("incorrect remote validation arguments")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	if local.Load() != 0 || len(calls) != 0 {
		t.Fatal("unexpected validation callback")
	}
	select {
	case data := <-logs:
		var record map[string]any
		if json.Unmarshal(data, &record) != nil || record["component"] != "gossip" || record["msg"] != "[p2p-gossip] Gossip dependency diagnostic" {
			t.Fatalf("unexpected router diagnostic: %s", data)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestPublishReadiness(t *testing.T) {
	ctx, net := routerNetwork(t)
	accept := func(context.Context, peer.ID, byte, []byte) bool { return true }
	a := openRouter(t, net, 1, accept, nil)
	raw := make([]byte, transaction.GenesisWithdrawalSize)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := Publish(canceled, a.Tx, raw); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publish: %v", err)
	}
	// Only the deadline of Publish itself means that there are no peers.
	if err := Publish(ctx, a.Tx, raw); !errors.Is(err, ErrNoPeers) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish without peers: %v", err)
	}
	b := openRouter(t, net, 2, accept, nil)
	connectRouters(t, ctx, net, a, b)
	if a.Tx.String() == b.Tx.String() || a.Block.String() == b.Block.String() {
		t.Fatal("shared topics across chains")
	}
	short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	if err := Publish(short, a.Tx, raw); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrNoPeers) || short.Err() == nil {
		t.Fatalf("different chain: %v", err)
	}
	c := openRouter(t, net, 1, accept, nil)
	sub := observeTopic(t, c.Tx)
	connectRouters(t, ctx, net, a, c)
	if err := Publish(ctx, a.Tx, raw); err != nil {
		t.Fatal(err)
	}
	expectDelivery(t, ctx, sub, a.id, raw)
}

func TestRemoteIgnoreAndLocalRetry(t *testing.T) {
	ctx, net := routerNetwork(t)
	accept := func(context.Context, peer.ID, byte, []byte) bool { return true }
	a := openRouter(t, net, 1, accept, nil)
	b := openRouter(t, net, 1, accept, nil)
	var attempts atomic.Int32
	ignored := make(chan peer.ID, 1)
	receiver := openRouter(t, net, 1, func(_ context.Context, id peer.ID, _ byte, raw []byte) bool {
		if raw[0] == 1 && attempts.Add(1) == 1 {
			ignored <- id
			return false
		}
		return true
	}, nil)
	sub := observeTopic(t, receiver.Tx)
	// Only the receiver connects to both publishers. No ledger or sync path is involved.
	connectRouters(t, ctx, net, a, receiver)
	raw := make([]byte, transaction.GenesisWithdrawalSize)
	raw[0] = 1
	if err := Publish(ctx, a.Tx, raw); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-ignored:
		if id != a.id {
			t.Fatal("unexpected first sender")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	connectRouters(t, ctx, net, b, receiver)
	if err := Publish(ctx, b.Tx, raw); err != nil {
		t.Fatal(err)
	}
	// A distinct message proves that the second publisher can reach the receiver.
	control := bytes.Clone(raw)
	control[0] = 2
	if err := Publish(ctx, b.Tx, control); err != nil {
		t.Fatal(err)
	}
	expectDelivery(t, ctx, sub, b.id, control)
	if err := Publish(ctx, receiver.Tx, raw); err != nil {
		t.Fatal(err)
	}
	expectDelivery(t, ctx, sub, receiver.id, raw)
	if attempts.Load() != 1 {
		t.Fatalf("validation attempts: %d", attempts.Load())
	}
}

func TestRemoteAuthorization(t *testing.T) {
	ctx, net := routerNetwork(t)
	sender := openRouter(t, net, 1, func(context.Context, peer.ID, byte, []byte) bool { return true }, nil)
	var calls atomic.Int32
	receiver := openRouter(t, net, 1, func(context.Context, peer.ID, byte, []byte) bool { calls.Add(1); return true }, nil)
	sub := observeTopic(t, receiver.Tx)
	connectRouters(t, ctx, net, sender, receiver)
	send := func(tag byte) []byte {
		t.Helper()
		raw := make([]byte, transaction.GenesisWithdrawalSize)
		raw[0] = tag
		if err := Publish(ctx, sender.Tx, raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	expectDelivery(t, ctx, sub, sender.id, send(1))
	receiver.blocked.Store(true)
	send(2)
	window, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	if _, err := sub.Next(window); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked sender: %v", err)
	}
	receiver.blocked.Store(false)
	expectDelivery(t, ctx, sub, sender.id, send(3))
	if calls.Load() != 2 {
		t.Fatalf("unexpected validation count: %d", calls.Load())
	}
}
