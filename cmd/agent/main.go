package main

import (
	"flag"
	"fmt"
	"os"

	"agnigate-thin-client/internal/agent"
	"agnigate-thin-client/internal/config"
	"agnigate-thin-client/internal/logging"
)

func main() {
	configPath := flag.String("config", "configs/agent.json", "path to the agent JSON configuration")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load configuration:", err)
		os.Exit(1)
	}
	logger, err := logging.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "initialize logger:", err)
		os.Exit(1)
	}
	agentProcess, err := agent.New(cfg, *configPath, logger)
	if err != nil {
		logger.Error("initialize agent", "error", err)
		os.Exit(1)
	}

	ctx, stop := signalContext()
	defer stop()
	logger.Info("agent starting", "agent_id", cfg.AgentID, "telemetry_interval_seconds", cfg.TelemetryIntervalSeconds)
	if err := agentProcess.Run(ctx); err != nil {
		logger.Error("agent stopped with error", "error", err)
		os.Exit(1)
	}
	logger.Info("agent stopped")
}
