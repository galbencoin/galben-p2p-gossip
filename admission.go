package gossip

import (
	"context"
	"slices"
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	// Remote messages and payload bytes held per topic, including those being
	// validated. A single peer can use up to a quarter of each limit.
	maxPendingMessages = 1024
	maxPendingBytes    = 32 << 20
	peerShare          = 4
)

// load counts the messages of one peer.
type load struct{ running, messages, bytes int }

// turn is a message waiting for a validator. Closing ready grants the turn.
type turn struct {
	id    peer.ID
	ready chan struct{}
}

// admission makes remote messages wait for a free validator. GossipSub marks
// a message as seen before applying its own concurrency limit, so a message
// dropped there also suppresses the copies sent by other peers.
type admission struct {
	workers, perPeer int
	mu               sync.Mutex
	running, bytes   int
	peers            map[peer.ID]*load
	waiting          []*turn
}

// newAdmission creates an empty queue with total and per-peer limits.
func newAdmission(workers, perPeer int) *admission {
	return &admission{workers: workers, perPeer: perPeer, peers: make(map[peer.ID]*load)}
}

// enter waits in arrival order, skipping peers that use all their validators.
// It returns nil when a limit is exceeded or the context ends.
func (a *admission) enter(ctx context.Context, id peer.ID, size int) func() {
	a.mu.Lock()
	p := a.peers[id]
	if p == nil {
		p = new(load)
	}
	if a.bytes+size > maxPendingBytes || p.bytes+size > maxPendingBytes/peerShare || p.messages >= maxPendingMessages/peerShare {
		a.mu.Unlock()
		return nil
	}
	a.peers[id] = p
	a.bytes += size
	p.bytes += size
	p.messages++
	t := &turn{id, make(chan struct{})}
	a.waiting = append(a.waiting, t)
	a.dispatch()
	a.mu.Unlock()
	select {
	case <-t.ready:
		return func() { a.leave(t, size) }
	case <-ctx.Done():
		a.leave(t, size)
		return nil
	}
}

// leave also handles a turn granted while its context was ending.
func (a *admission) leave(t *turn, size int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p := a.peers[t.id]
	if i := slices.Index(a.waiting, t); i >= 0 {
		a.waiting = slices.Delete(a.waiting, i, i+1)
	} else {
		a.running--
		p.running--
	}
	a.bytes -= size
	p.bytes -= size
	p.messages--
	if p.messages == 0 {
		delete(a.peers, t.id)
	}
	a.dispatch()
}

// dispatch grants turns in arrival order while there are free validators.
// The caller holds mu.
func (a *admission) dispatch() {
	for i := 0; i < len(a.waiting) && a.running < a.workers; {
		t := a.waiting[i]
		p := a.peers[t.id]
		if p.running >= a.perPeer {
			i++
			continue
		}
		a.running++
		p.running++
		a.waiting = slices.Delete(a.waiting, i, i+1)
		close(t.ready)
	}
}
