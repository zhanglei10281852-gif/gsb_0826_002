package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"athena/internal/config"
	"athena/internal/obs"
	"athena/internal/server"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger := obs.NewLogger(cfg.Logging.Level, cfg.Logging.Format)
	logger.Info("starting athena reverse proxy", "config", *configPath)

	srv, err := server.New(cfg, logger)
	if err != nil {
		logger.Error("failed to create server", "err", err)
		os.Exit(1)
	}

	go func() {
		time.Sleep(100 * time.Millisecond)
		srv.WaitForSignal()
	}()

	if err := srv.ListenAndServe(); err != nil {
		logger.Error("server error", "err", err)
		os.Exit(1)
	}
}
