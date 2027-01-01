// Package gossip announces transactions and compact blocks over GossipSub.
// The decision to forward a message belongs to the caller.
package gossip

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"galben.org/node/internal/crypto"
	"galben.org/node/internal/p2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

// ID identifies a message by its topic and content, so that identical copies
// from different peers are treated as one.
func ID(m *pb.Message) string {
	h := crypto.SHA3Sum384(append([]byte(m.GetTopic()), m.Data...))
	return string(h[:])
}

// Messages queued by the router per peer before sending and for all peers
// before validation. It drops the excess, so allow for short bursts.
const routerQueueSize = 256

// Topics holds the topics used to publish. Wait blocks until the consumers of
// their subscriptions finish.
type Topics struct {
	Tx, Block *pubsub.Topic
	consumers *sync.WaitGroup
}

// subscription is the part of a pubsub subscription that consume needs. Tests
// replace it.
type subscription interface {
	Next(context.Context) (*pubsub.Message, error)
	Cancel()
}

// Validate is the port through which the service evaluates a remote message.
// It receives the peer that delivered it, the message type and the payload.
// It returns true to forward the message.
type Validate func(context.Context, peer.ID, byte, []byte) bool

// OpenWithLogger joins the transaction and block topics of a chain and starts
// one consumer for each of them.
func OpenWithLogger(ctx context.Context, h host.Host, chain [32]byte, allowed func(peer.ID) bool, validate Validate, report func(byte, error), logger *slog.Logger) (Topics, error) {
	topics := Topics{consumers: new(sync.WaitGroup)}
	// Messages carry no router signature or author. Their content is signed
	// instead.
	options := []pubsub.Option{pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithMessageIdFn(ID), pubsub.WithMaxMessageSize(p2p.MaxGossipPayloadSize + 65536), pubsub.WithPeerOutboundQueueSize(routerQueueSize), pubsub.WithValidateQueueSize(routerQueueSize), pubsub.WithSeenMessagesTTL(10 * time.Minute), pubsub.WithPeerFilter(func(id peer.ID, _ string) bool { return allowed(id) })}
	log := discard
	if logger != nil {
		log = logger.With("component", "gossip")
		options = append(options, pubsub.WithLogger(slog.New(dependencyHandler{log})))
	}
	ps, e := pubsub.NewGossipSub(ctx, h, options...)
	if e != nil {
		return topics, e
	}
	for _, k := range []byte{p2p.MessageTx, p2p.MessageCompactBlock} {
		name, target, pending := p2p.TransactionsTopicFormat, &topics.Tx, newAdmission(32, 32)
		if k == p2p.MessageCompactBlock {
			// Validation can wait for the sender to supply missing data. A silent
			// peer must leave reconstruction slots of the service to the others.
			name, target, pending = p2p.BlocksTopicFormat, &topics.Block, newAdmission(32, 2)
		}
		topic := fmt.Sprintf(name, fmt.Sprintf("%x", chain))
		// drop records a message that does not reach the service.
		drop := func(id peer.ID, size int, reason string) pubsub.ValidationResult {
			log.Debug("[p2p-gossip] Message dropped", "topic", topicName(k), "peer_id", id.String(), "bytes", size, "reason", reason)
			return pubsub.ValidationIgnore
		}
		validator := func(c context.Context, id peer.ID, m *pubsub.Message) pubsub.ValidationResult {
			if p2p.CheckSize(k, uint32(len(m.Data))) != nil {
				return drop(id, len(m.Data), "invalid_size")
			}
			// Local messages were validated before publishing.
			if id == h.ID() {
				return pubsub.ValidationAccept
			}
			if !allowed(id) {
				return drop(id, len(m.Data), "peer_not_accepted")
			}
			leave := pending.enter(c, id, len(m.Data))
			if leave == nil {
				return drop(id, len(m.Data), "queue_limit")
			}
			defer leave()
			// The peer may have been rejected while the message was waiting.
			if allowed(id) && validate(c, id, k, m.Data) {
				return pubsub.ValidationAccept
			}
			return pubsub.ValidationIgnore
		}
		if e = ps.RegisterTopicValidator(topic, validator, pubsub.WithValidatorConcurrency(maxPendingMessages), pubsub.WithValidatorTimeout(12*time.Minute)); e != nil {
			return topics, e
		}
		*target, e = ps.Join(topic)
		if e != nil {
			return topics, e
		}
		joined := *target
		sub, e := joined.Subscribe()
		if e != nil {
			return topics, e
		}
		log.Debug("[p2p-gossip] Topic joined", "topic", topicName(k))
		failed := false
		topics.consumers.Go(func() {
			consume(ctx, sub, func() (subscription, error) {
				return joined.Subscribe()
			}, func(err error) {
				// The error can contain arbitrary text of the dependency.
				if err != nil && !failed {
					log.Warn("[p2p-gossip] Subscription failed; retry scheduled", "topic", topicName(k))
				} else if err == nil && failed {
					log.Info("[p2p-gossip] Subscription recovered", "topic", topicName(k))
				}
				failed = err != nil
				if report != nil {
					if err != nil {
						err = fmt.Errorf("subscription %s: %w", topic, err)
					}
					report(k, err)
				}
			})
		})
	}
	return topics, nil
}

// Wait blocks until the consumers finish. Cancel the context first.
func (t Topics) Wait() {
	if t.consumers != nil {
		t.consumers.Wait()
	}
}

// consume keeps a subscription active. After an error it subscribes again
// with a delay that doubles from one second to one minute.
func consume(ctx context.Context, sub subscription, subscribe func() (subscription, error), report func(error)) {
	var delay time.Duration
	var err error
	for {
		for ctx.Err() == nil {
			if _, err = sub.Next(ctx); err != nil {
				break
			}
			// A replacement can fail immediately. Confirm recovery on the first delivery.
			if delay != 0 && ctx.Err() == nil {
				report(nil)
				delay = 0
			}
		}
		sub.Cancel()
		for {
			if ctx.Err() != nil {
				return
			}
			report(err)
			delay = min(time.Minute, max(time.Second, 2*delay))
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			if ctx.Err() != nil {
				return
			}
			sub, err = subscribe()
			if err == nil {
				break
			}
		}
	}
}

// ErrNoPeers means that no peer exchanged messages of the topic with this node
// before the publishing deadline.
var ErrNoPeers = errors.New("no gossip peers for the topic")

// A subscription may be visible before the first mesh heartbeat.
func Publish(ctx context.Context, t *pubsub.Topic, raw []byte) error {
	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := t.Publish(limited, raw, pubsub.WithReadiness(pubsub.MinTopicSize(1)))
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return errors.Join(ErrNoPeers, err)
	}
	return err
}
