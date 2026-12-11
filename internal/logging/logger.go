// Package logging creates configured structured loggers for the agent.
package logging

import (
	"fmt"
	"log/slog"
	"os"
	"strings"

	"agnigate-thin-client/internal/config"
)

// New creates a text logger that writes structured log records to standard output.
func New(cfg config.Config) (*slog.Logger, error) {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(cfg.LogLevel)) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return nil, fmt.Errorf("unsupported log level %q: want debug, info, warn, or error", cfg.LogLevel)
	}

	options := &slog.HandlerOptions{Level: level}
	handler := slog.NewTextHandler(os.Stdout, options)
	return slog.New(handler), nil
}
