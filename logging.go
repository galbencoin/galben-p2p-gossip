package gossip

import (
	"context"
	"log/slog"
)

// Pubsub has its own logger independent of the libp2p logging bridge.
// Keep severity but never forward arbitrary dependency messages or attributes.
type dependencyHandler struct{ logger *slog.Logger }

// These methods implement slog.Handler.
func (h dependencyHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.logger.Enabled(ctx, level)
}
func (h dependencyHandler) Handle(ctx context.Context, r slog.Record) error {
	h.logger.Log(ctx, r.Level, "Gossip dependency diagnostic")
	return nil
}
func (h dependencyHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h dependencyHandler) WithGroup(string) slog.Handler      { return h }
