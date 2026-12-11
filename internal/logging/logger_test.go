package logging

import (
	"context"
	"log/slog"
	"testing"

	"agnigate-thin-client/internal/config"
)

func TestNewConfiguresSupportedLevels(t *testing.T) {
	tests := []struct {
		name         string
		configured   string
		minimumLevel slog.Level
	}{
		{name: "debug", configured: "debug", minimumLevel: slog.LevelDebug},
		{name: "info", configured: "info", minimumLevel: slog.LevelInfo},
		{name: "warn", configured: "warn", minimumLevel: slog.LevelWarn},
		{name: "error", configured: "error", minimumLevel: slog.LevelError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, err := New(config.Config{LogLevel: tt.configured})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			if logger == nil {
				t.Fatal("New() returned a nil logger")
			}

			for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
				wantEnabled := level >= tt.minimumLevel
				if got := logger.Handler().Enabled(context.Background(), level); got != wantEnabled {
					t.Errorf("handler enabled for %s = %t, want %t", level, got, wantEnabled)
				}
			}
		})
	}
}

func TestNewRejectsInvalidLevel(t *testing.T) {
	logger, err := New(config.Config{LogLevel: "verbose"})
	if err == nil {
		t.Fatal("New() error = nil, want invalid-level error")
	}
	if logger != nil {
		t.Errorf("New() logger = %v, want nil for invalid level", logger)
	}
}
