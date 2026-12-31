// Messages of the dependency must not reach the log.

package gossip

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
)

func TestDependencyLogging(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(dependencyHandler{slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	logger.Info("hidden secret")
	logger.With("password", "secret").WithGroup("private").Warn("seed secret", "key", "secret")
	logger.Error("credential secret")
	decoder := json.NewDecoder(&logs)
	for _, level := range []string{"WARN", "ERROR"} {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if len(record) != 3 || record["time"] == nil || record["level"] != level || record["msg"] != "[p2p-gossip] Gossip dependency diagnostic" {
			t.Fatalf("unexpected diagnostic: %v", record)
		}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		t.Fatalf("unexpected trailing log data: %v", err)
	}
}
