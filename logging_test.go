package gossip

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestDependencyLogging(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(dependencyHandler{slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	logger.Info("hidden secret")
	logger.With("password", "secret").Warn("seed secret", "key", "secret")
	logger.Error("credential secret")
	if strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "INFO") ||
		!strings.Contains(logs.String(), "WARN") || !strings.Contains(logs.String(), "ERROR") {
		t.Fatal(logs.String())
	}
}
