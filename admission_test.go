// Queue of remote messages: order, limits and cancellation.

package gossip

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/p2p"
	"galben.org/node/internal/transaction"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestAdmissionOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAdmission(3, 2)
		var mu sync.Mutex
		var order []string
		finish := make(map[string]chan struct{})
		start := func(id peer.ID, name string) {
			done := make(chan struct{})
			finish[name] = done
			go func() {
				leave := a.enter(t.Context(), id, 1)
				if leave == nil {
					t.Error("message dropped", name)
					return
				}
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				<-done
				leave()
			}()
			synctest.Wait()
		}
		check := func(want ...string) {
			t.Helper()
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(order, want) {
				t.Fatal("wrong order", order, want)
			}
		}
		for _, name := range []string{"a1", "a2", "a3", "b1", "b2", "a4"} {
			start(peer.ID(name[:1]), name)
		}
		// The third message of one peer does not hold back another peer.
		check("a1", "a2", "b1")
		close(finish["b1"])
		synctest.Wait()
		check("a1", "a2", "b1", "b2")
		close(finish["a1"])
		synctest.Wait()
		check("a1", "a2", "b1", "b2", "a3")
		close(finish["b2"])
		synctest.Wait()
		check("a1", "a2", "b1", "b2", "a3")
		close(finish["a3"])
		synctest.Wait()
		check("a1", "a2", "b1", "b2", "a3", "a4")
		close(finish["a2"])
		close(finish["a4"])
		synctest.Wait()
		if a.running != 0 || a.bytes != 0 || len(a.peers) != 0 || len(a.waiting) != 0 {
			t.Fatal("retained state", a.running, a.bytes, len(a.peers), len(a.waiting))
		}
	})
}

func TestAdmissionLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAdmission(1, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var dropped, canceled atomic.Int32
		enter := func(id peer.ID, size int) {
			go func() {
				if a.enter(ctx, id, size) != nil {
					return
				}
				if ctx.Err() == nil {
					dropped.Add(1)
				} else {
					canceled.Add(1)
				}
			}()
		}
		const messages, size = maxPendingMessages / peerShare, maxPendingBytes / peerShare
		for range messages {
			enter("count", 1)
		}
		synctest.Wait()
		if dropped.Load() != 0 {
			t.Fatal("early limit")
		}
		enter("count", 1)
		synctest.Wait()
		if dropped.Load() != 1 {
			t.Fatal("unlimited messages per peer")
		}
		enter("size", size)
		synctest.Wait()
		if dropped.Load() != 1 {
			t.Fatal("early size limit")
		}
		enter("size", 1)
		synctest.Wait()
		if dropped.Load() != 2 {
			t.Fatal("unlimited size per peer")
		}
		for i := range peerShare - 2 {
			enter(peer.ID(fmt.Sprint(i)), size)
		}
		enter("rest", size-messages)
		synctest.Wait()
		if dropped.Load() != 2 || a.bytes != maxPendingBytes {
			t.Fatal("unused capacity", dropped.Load(), a.bytes)
		}
		enter("last", 1)
		synctest.Wait()
		if dropped.Load() != 3 || a.peers["last"] != nil {
			t.Fatal("unlimited total size")
		}
		cancel()
		synctest.Wait()
		// Only the message that took the single turn remains.
		if canceled.Load() != messages+peerShare-1 || a.running != 1 || a.bytes != 1 || len(a.peers) != 1 || len(a.waiting) != 0 {
			t.Fatal("wrong cancellation", canceled.Load(), a.running, a.bytes, len(a.peers), len(a.waiting))
		}
	})
}

func TestAdmissionReuse(t *testing.T) {
	a := newAdmission(2, 2)
	// An open message keeps the entry of the peer alive between the others.
	hold := a.enter(t.Context(), "a", 1)
	for i := range peerShare + 1 {
		leave := a.enter(t.Context(), "a", maxPendingBytes/peerShare-1)
		if leave == nil {
			t.Fatal("finished message still counted", i)
		}
		leave()
	}
	hold()
	if a.running != 0 || a.bytes != 0 || len(a.peers) != 0 {
		t.Fatal("retained state", a.running, a.bytes, len(a.peers))
	}
}

func TestAdmissionCancellation(t *testing.T) {
	a := newAdmission(1, 1)
	leave := a.enter(t.Context(), "a", 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	if a.enter(ctx, "b", 1) != nil {
		t.Fatal("turn granted without a free validator")
	}
	if a.running != 1 || a.bytes != 1 || len(a.peers) != 1 || len(a.waiting) != 0 {
		t.Fatal("canceled message retained", a.running, a.bytes, len(a.peers), len(a.waiting))
	}
	leave()
	if leave = a.enter(t.Context(), "b", 1); leave == nil {
		t.Fatal("turn not released")
	}
	leave()
}

func TestAdmissionConcurrency(t *testing.T) {
	a := newAdmission(4, 2)
	var running, highest atomic.Int32
	var group sync.WaitGroup
	for i := range 200 {
		group.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i%5)*time.Millisecond)
			defer cancel()
			if i%2 == 0 {
				ctx = t.Context()
			}
			leave := a.enter(ctx, peer.ID(fmt.Sprint(i%7)), i)
			if leave == nil {
				return
			}
			n := running.Add(1)
			for old := highest.Load(); n > old && !highest.CompareAndSwap(old, n); old = highest.Load() {
			}
			time.Sleep(100 * time.Microsecond)
			running.Add(-1)
			leave()
		})
	}
	group.Wait()
	if highest.Load() > 4 || a.running != 0 || a.bytes != 0 || len(a.peers) != 0 || len(a.waiting) != 0 {
		t.Fatal("wrong state", highest.Load(), a.running, a.bytes, len(a.peers), len(a.waiting))
	}
}

// Transactions that arrive while validation is blocked must be processed
// later. GossipSub would suppress any other copy of a dropped message.
func TestRemoteBurst(t *testing.T) {
	ctx, net := routerNetwork(t)
	sender := openRouter(t, net, 1, func(context.Context, peer.ID, byte, []byte) bool { return true }, nil)
	gate := make(chan struct{})
	const count = 200
	calls := make(chan uint32, 2*count)
	var running, highest atomic.Int32
	receiver := openRouter(t, net, 1, func(c context.Context, _ peer.ID, _ byte, raw []byte) bool {
		n := running.Add(1)
		defer running.Add(-1)
		for old := highest.Load(); n > old && !highest.CompareAndSwap(old, n); old = highest.Load() {
		}
		select {
		case <-gate:
		case <-c.Done():
			return false
		}
		calls <- binary.BigEndian.Uint32(raw)
		return true
	}, nil)
	connectRouters(t, ctx, net, sender, receiver)
	for i := range uint32(count) {
		raw := make([]byte, transaction.GenesisWithdrawalSize)
		binary.BigEndian.PutUint32(raw, i)
		if err := Publish(ctx, sender.Tx, raw); err != nil {
			t.Fatal(err)
		}
	}
	for highest.Load() < 32 {
		if ctx.Err() != nil {
			t.Fatal("idle validators", highest.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Let the rest of the burst arrive before the first validation ends.
	time.Sleep(500 * time.Millisecond)
	close(gate)
	seen := make(map[uint32]bool)
	for len(seen) < count {
		select {
		case i := <-calls:
			if seen[i] {
				t.Fatal("validated twice", i)
			}
			seen[i] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("validated %d of %d transactions", len(seen), count)
		}
	}
	if highest.Load() > 32 {
		t.Fatal("too many validations at once", highest.Load())
	}
}

func TestStalledBlockPeer(t *testing.T) {
	ctx, net := routerNetwork(t)
	accept := func(context.Context, peer.ID, byte, []byte) bool { return true }
	stalled, honest := openRouter(t, net, 1, accept, nil), openRouter(t, net, 1, accept, nil)
	started, release := make(chan byte, 8), make(chan struct{})
	receiver := openRouter(t, net, 1, func(c context.Context, id peer.ID, _ byte, raw []byte) bool {
		started <- raw[0]
		if id == stalled.id {
			select {
			case <-release:
			case <-c.Done():
			}
			return false
		}
		return true
	}, nil)
	sub := observeTopic(t, receiver.Block)
	connectRouters(t, ctx, net, stalled, receiver)
	connectRouters(t, ctx, net, honest, receiver)
	announce := func(from *testRouter, tag byte) []byte {
		t.Helper()
		raw := make([]byte, p2p.CompactBlockPrefixSize+16)
		raw[0] = tag
		if err := Publish(ctx, from.Block, raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	next := func() byte {
		t.Helper()
		select {
		case tag := <-started:
			return tag
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return 0
		}
	}
	for tag := range byte(4) {
		announce(stalled, tag)
	}
	next()
	next()
	expectDelivery(t, ctx, sub, honest.id, announce(honest, 9))
	if tag := next(); tag != 9 || len(started) != 0 {
		t.Fatal("stalled peer exceeded its share", tag, len(started))
	}
	close(release)
	if a, b := next(), next(); a >= 4 || b >= 4 {
		t.Fatal("waiting blocks not validated", a, b)
	}
}

// A peer can lose its authorization while its messages wait.
func TestWaitingAuthorization(t *testing.T) {
	ctx, net := routerNetwork(t)
	sender := openRouter(t, net, 1, func(context.Context, peer.ID, byte, []byte) bool { return true }, nil)
	started, release := make(chan struct{}, 8), make(chan struct{})
	receiver := openRouter(t, net, 1, func(c context.Context, _ peer.ID, _ byte, _ []byte) bool {
		started <- struct{}{}
		select {
		case <-release:
		case <-c.Done():
		}
		return true
	}, nil)
	connectRouters(t, ctx, net, sender, receiver)
	for tag := range byte(3) {
		raw := make([]byte, p2p.CompactBlockPrefixSize+16)
		raw[0] = tag
		if err := Publish(ctx, sender.Block, raw); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	time.Sleep(200 * time.Millisecond)
	receiver.blocked.Store(true)
	close(release)
	select {
	case <-started:
		t.Fatal("validated a message from a rejected peer")
	case <-time.After(250 * time.Millisecond):
	}
}
