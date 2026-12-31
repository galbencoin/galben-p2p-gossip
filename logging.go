package gossip

import (
	"context"
	"log/slog"

	"galben.org/node/internal/p2p"
)

// Pubsub has its own logger independent of the libp2p logging bridge.
// Keep severity but never forward arbitrary dependency messages or attributes.
type dependencyHandler struct{ logger *slog.Logger }

// These methods implement slog.Handler.
func (h dependencyHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.logger.Enabled(ctx, level)
}
func (h dependencyHandler) Handle(ctx context.Context, r slog.Record) error {
	h.logger.Log(ctx, r.Level, "[p2p-gossip] Gossip dependency diagnostic")
	return nil
}
func (h dependencyHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h dependencyHandler) WithGroup(string) slog.Handler      { return h }

// discard receives the messages of the topics without a logger.
var discard = slog.New(slog.DiscardHandler)

// topicName returns the name that identifies a topic in the messages.
func topicName(k byte) string {
	if k == p2p.MessageCompactBlock {
		return "blocks"
	}
	return "transactions"
}
