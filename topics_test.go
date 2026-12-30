// Message identifiers and recovery of subscriptions.

package gossip

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/crypto"
	"galben.org/node/internal/p2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestMessageID(t *testing.T) {
	topic := func(format string, chain byte) string {
		return fmt.Sprintf(format, fmt.Sprintf("%x", [32]byte{chain}))
	}
	tx := topic(p2p.TransactionsTopicFormat, 1)
	seen := make(map[string]bool)
	for _, test := range []struct {
		name, topic string
		data        []byte
	}{
		{"original", tx, []byte{1, 2}},
		{"chain", topic(p2p.TransactionsTopicFormat, 2), []byte{1, 2}},
		{"type", topic(p2p.BlocksTopicFormat, 1), []byte{1, 2}},
		{"payload", tx, []byte{1, 3}},
	} {
		m := &pb.Message{Topic: &test.topic, Data: test.data}
		want := crypto.SHA3Sum384(append([]byte(test.topic), test.data...))
		id := ID(m)
		if len(id) != 48 || id != string(want[:]) || ID(m) != id || seen[id] {
			t.Fatalf("%s: unexpected message ID %x", test.name, id)
		}
		seen[id] = true
	}
}

type testSubscription struct {
	events              chan error
	delivered, canceled atomic.Int32
}

func (s *testSubscription) Next(ctx context.Context) (*pubsub.Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-s.events:
		if err != nil {
			return nil, err
		}
		s.delivered.Add(1)
		return &pubsub.Message{}, nil
	}
}

func (s *testSubscription) Cancel() { s.canceled.Add(1) }

// Recovery callbacks run on consumer goroutines. Take a consistent snapshot
// of their state independently of the simulated clock.
type testRecovery struct {
	mu       sync.Mutex
	attempts int
	reports  []error
}

func (r *testRecovery) attempt() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts++
	return r.attempts
}

func (r *testRecovery) report(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reports = append(r.reports, err)
}

func (r *testRecovery) snapshot() (int, []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts, slices.Clone(r.reports)
}

func TestSubscriptionRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tx := &testSubscription{events: make(chan error, 1)}
		blocks := &testSubscription{events: make(chan error, 1)}
		replacement := &testSubscription{events: make(chan error, 1)}
		topics := Topics{consumers: new(sync.WaitGroup)}
		failed := errors.New("subscribe failed")
		var recovery testRecovery
		topics.consumers.Go(func() {
			consume(ctx, tx, func() (subscription, error) {
				if tx.canceled.Load() != 1 {
					t.Error("previous subscription still active")
				}
				if recovery.attempt() == 1 {
					return nil, failed
				}
				return replacement, nil
			}, recovery.report)
		})
		topics.consumers.Go(func() {
			consume(ctx, blocks, func() (subscription, error) {
				t.Error("unexpected block retry")
				return nil, failed
			}, func(err error) { t.Errorf("unexpected block report: %v", err) })
		})
		tx.events <- context.Canceled
		synctest.Wait()
		attempts, reports := recovery.snapshot()
		if len(reports) != 1 || reports[0] != context.Canceled || attempts != 0 {
			t.Fatal("missing interruption or premature retry")
		}
		time.Sleep(time.Second)
		blocks.events <- nil
		synctest.Wait()
		attempts, reports = recovery.snapshot()
		if attempts != 1 || len(reports) != 2 || reports[1] != failed || blocks.delivered.Load() != 1 {
			t.Fatal("retry failure affected block delivery or was not reported")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		attempts, reports = recovery.snapshot()
		if attempts != 2 || len(reports) != 2 {
			t.Fatal("unexpected retry count or premature recovery")
		}
		replacement.events <- nil
		synctest.Wait()
		_, reports = recovery.snapshot()
		if replacement.delivered.Load() != 1 || len(reports) != 3 || reports[2] != nil {
			t.Fatal("expected one delivery and one recovery report")
		}
		replacement.events <- nil
		synctest.Wait()
		if _, reports = recovery.snapshot(); replacement.delivered.Load() != 2 || len(reports) != 3 {
			t.Fatal("recovery reported again")
		}
		cancel()
		topics.Wait()
		attempts, reports = recovery.snapshot()
		if attempts != 2 || len(reports) != 3 || replacement.canceled.Load() != 1 || blocks.canceled.Load() != 1 {
			t.Fatal("unexpected shutdown behavior")
		}
	})
}

func TestSubscriptionBackoffAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		failed := errors.New("interrupted")
		broken := func() *testSubscription {
			sub := &testSubscription{events: make(chan error, 1)}
			sub.events <- failed
			return sub
		}
		var recovery testRecovery
		done := make(chan struct{})
		go func() {
			defer close(done)
			consume(ctx, broken(), func() (subscription, error) {
				recovery.attempt()
				return broken(), nil
			}, func(err error) {
				if err != failed {
					t.Error("unstable subscription reported as healthy")
				}
				recovery.report(err)
			})
		}()
		synctest.Wait()
		for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
			time.Sleep(time.Duration(seconds)*time.Second - time.Nanosecond)
			synctest.Wait()
			attempts, _ := recovery.snapshot()
			if attempts != i {
				t.Fatal("early retry", attempts)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			attempts, reports := recovery.snapshot()
			if attempts != i+1 || len(reports) != attempts+1 {
				t.Fatal("unexpected retry schedule", attempts, len(reports))
			}
		}
		start := time.Now()
		cancel()
		<-done
		attempts, reports := recovery.snapshot()
		if time.Since(start) != 0 || attempts != 8 || len(reports) != 9 {
			t.Fatal("shutdown did not interrupt backoff")
		}
	})
}
