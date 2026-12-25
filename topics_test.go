package gossip

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/crypto"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestMessageID(t *testing.T) {
	topic := "/galben/example"
	m := &pb.Message{Topic: &topic, Data: []byte{1, 2}}
	want := crypto.SHA3Sum384(append([]byte(topic), 1, 2))
	if ID(m) != string(want[:]) {
		t.Fatal("topic binding")
	}
}

type testSubscription struct {
	events              chan error
	delivered, canceled int
}

func (s *testSubscription) Next(ctx context.Context) (*pubsub.Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-s.events:
		if err != nil {
			return nil, err
		}
		s.delivered++
		return &pubsub.Message{}, nil
	}
}

func (s *testSubscription) Cancel() { s.canceled++ }

func TestSubscriptionRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tx := &testSubscription{events: make(chan error, 1)}
		blocks := &testSubscription{events: make(chan error, 1)}
		replacement := &testSubscription{events: make(chan error, 1)}
		topics := Topics{consumers: new(sync.WaitGroup)}
		failed := errors.New("subscribe failed")
		var reports []error
		attempts := 0
		topics.consumers.Go(func() {
			consume(ctx, tx, func() (subscription, error) {
				if tx.canceled != 1 {
					t.Error("previous subscription still active")
				}
				attempts++
				if attempts == 1 {
					return nil, failed
				}
				return replacement, nil
			}, func(err error) { reports = append(reports, err) })
		})
		topics.consumers.Go(func() {
			consume(ctx, blocks, func() (subscription, error) {
				t.Error("unexpected block retry")
				return nil, failed
			}, func(err error) { t.Errorf("unexpected block report: %v", err) })
		})
		tx.events <- context.Canceled
		synctest.Wait()
		if len(reports) != 1 || reports[0] != context.Canceled || attempts != 0 {
			t.Fatal("missing interruption or premature retry")
		}
		time.Sleep(time.Second)
		blocks.events <- nil
		synctest.Wait()
		if attempts != 1 || len(reports) != 2 || reports[1] != failed || blocks.delivered != 1 {
			t.Fatal("retry failure affected block delivery or was not reported")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if attempts != 2 || len(reports) != 2 {
			t.Fatal("unexpected retry count or premature recovery")
		}
		replacement.events <- nil
		synctest.Wait()
		if replacement.delivered != 1 || len(reports) != 3 || reports[2] != nil {
			t.Fatal("expected one delivery and one recovery report")
		}
		cancel()
		topics.Wait()
		if attempts != 2 || len(reports) != 3 || replacement.canceled != 1 || blocks.canceled != 1 {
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
		var attempts, reports int
		done := make(chan struct{})
		go func() {
			defer close(done)
			consume(ctx, broken(), func() (subscription, error) {
				attempts++
				return broken(), nil
			}, func(err error) {
				if err != failed {
					t.Error("unstable subscription reported as healthy")
				}
				reports++
			})
		}()
		synctest.Wait()
		for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
			time.Sleep(time.Duration(seconds)*time.Second - time.Nanosecond)
			synctest.Wait()
			if attempts != i {
				t.Fatal("early retry", attempts)
			}
			time.Sleep(time.Nanosecond)
			synctest.Wait()
			if attempts != i+1 || reports != attempts+1 {
				t.Fatal("unexpected retry schedule", attempts, reports)
			}
		}
		start := time.Now()
		cancel()
		<-done
		if time.Since(start) != 0 || attempts != 8 || reports != 9 {
			t.Fatal("shutdown did not interrupt backoff")
		}
	})
}
