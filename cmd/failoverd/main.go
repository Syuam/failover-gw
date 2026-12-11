package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
	"github.com/Syuam/failover-gw/internal/persist"
	"github.com/Syuam/failover-gw/internal/server"
	"github.com/Syuam/failover-gw/internal/version"
)

func main() {
	configPath := flag.String("config", envOr("GATEWAY_CONFIG", "config.yaml"), "path to config.yaml")
	listen := flag.String("listen", "", "override listen address")
	check := flag.Bool("check", false, "validate the config and exit")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(version.String())
		return
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("load config failed", "path", *configPath, "err", err)
		os.Exit(1)
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *check {
		logger.Info("config ok",
			"path", *configPath, "listen", cfg.Listen,
			"upstreams", len(cfg.Upstreams), "models", len(cfg.Models),
			"window", cfg.Window.D())
		return
	}

	health := failover.NewHealth(cfg.CooldownBase.D(), cfg.CooldownMax.D(), cfg.OrderTimeout.D())
	reg := metrics.New()
	engine := failover.NewEngine(cfg, nil, health, reg, logger)

	// optional Redis persistence: memory is authoritative, every mutation is
	// written through in real time, startup hydrates the live keys back.
	if cfg.RedisURL != "" {
		rc, err := persist.Dial(cfg.RedisURL)
		if err != nil {
			logger.Error("redis unavailable, continuing purely in-memory", "err", err)
		} else {
			store := persist.NewStore(rc, "failover-gw")
			engine.SetStateWriter(persist.NewWriter(store, logger))
			if n := engine.HydrateFrom(store); n > 0 {
				logger.Info("state hydrated from redis", "entries", n)
			}
		}
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           server.New(cfg, engine, reg),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("failover-gw listening",
			"addr", cfg.Listen, "upstreams", len(cfg.Upstreams),
			"models", len(cfg.Models), "window", cfg.Window.D())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
