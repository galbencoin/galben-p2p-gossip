package gossip

import (
	"context"
	"fmt"
	"time"

	"galben.org/node/internal/crypto"
	"galben.org/node/internal/p2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

func ID(m *pb.Message) string {
	h := crypto.SHA3Sum384(append([]byte(m.GetTopic()), m.Data...))
	return string(h[:])
}

type Topics struct{ Tx, Block *pubsub.Topic }
type Validate func(context.Context, peer.ID, byte, []byte) bool

func Open(ctx context.Context, h host.Host, chain [32]byte, allowed func(peer.ID) bool, validate Validate, report func(byte, error)) (Topics, error) {
	var topics Topics
	ps, e := pubsub.NewGossipSub(ctx, h, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithMessageIdFn(ID), pubsub.WithMaxMessageSize(p2p.MaxGossipPayloadSize+65536), pubsub.WithSeenMessagesTTL(10*time.Minute), pubsub.WithPeerFilter(func(id peer.ID, _ string) bool { return allowed(id) }))
	if e != nil {
		return topics, e
	}
	for _, k := range []byte{p2p.MessageTx, p2p.MessageCompactBlock} {
		name, target, workers := p2p.TransactionsTopicFormat, &topics.Tx, 32
		if k == p2p.MessageCompactBlock {
			name, target, workers = p2p.BlocksTopicFormat, &topics.Block, 4
		}
		topic := fmt.Sprintf(name, fmt.Sprintf("%x", chain))
		validator := func(c context.Context, id peer.ID, m *pubsub.Message) pubsub.ValidationResult {
			if p2p.CheckSize(k, uint32(len(m.Data))) != nil {
				return pubsub.ValidationIgnore
			}
			if id == h.ID() || allowed(id) && validate(c, id, k, m.Data) {
				return pubsub.ValidationAccept
			}
			return pubsub.ValidationIgnore
		}
		if e = ps.RegisterTopicValidator(topic, validator, pubsub.WithValidatorConcurrency(workers), pubsub.WithValidatorTimeout(12*time.Minute)); e != nil {
			return topics, e
		}
		*target, e = ps.Join(topic)
		if e != nil {
			return topics, e
		}
		sub, e := (*target).Subscribe()
		if e != nil {
			return topics, e
		}
		go func() {
			defer sub.Cancel()
			for {
				if _, e := sub.Next(ctx); e != nil {
					if ctx.Err() == nil && report != nil {
						report(k, fmt.Errorf("subscription %s: %w", topic, e))
					}
					return
				}
			}
		}()
	}
	return topics, nil
}

// A subscription may be visible before the first mesh heartbeat.
func Publish(ctx context.Context, t *pubsub.Topic, raw []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return t.Publish(ctx, raw, pubsub.WithReadiness(pubsub.MinTopicSize(1)))
}
