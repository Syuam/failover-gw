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

func convertHealth(in []persist.HealthState) interface{} {
	out := make([]failover.HealthExport, len(in))
	for i, x := range in {
		out[i] = failover.HealthExport(x)
	}
	return out
}

func convertSticky(in []persist.StickyState) interface{} {
	out := make([]failover.StickyExport, len(in))
	for i, x := range in {
		out[i] = failover.StickyExport(x)
	}
	return out
}

func convertStats(in []persist.StatsState) interface{} {
	out := make([]failover.StatsExport, len(in))
	for i, x := range in {
		out[i] = failover.StatsExport(x)
	}
	return out
}

func convertHealthBack(in interface{}) []persist.HealthState {
	items, _ := in.([]failover.HealthExport)
	out := make([]persist.HealthState, len(items))
	for i, x := range items {
		out[i] = persist.HealthState(x)
	}
	return out
}

func convertStickyBack(in interface{}) []persist.StickyState {
	items, _ := in.([]failover.StickyExport)
	out := make([]persist.StickyState, len(items))
	for i, x := range items {
		out[i] = persist.StickyState(x)
	}
	return out
}

func convertStatsBack(in interface{}) []persist.StatsState {
	items, _ := in.([]failover.StatsExport)
	out := make([]persist.StatsState, len(items))
	for i, x := range items {
		out[i] = persist.StatsState(x)
	}
	return out
}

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

	// optional Redis persistence: hydrate first, then flush every few seconds
	if cfg.RedisURL != "" {
		rc, err := persist.Dial(cfg.RedisURL)
		if err != nil {
			logger.Error("redis unavailable, continuing purely in-memory", "err", err)
		} else {
			flusher := persist.NewFlusher(rc, "failover-gw", 3600, logger)
			if snap := flusher.Load(); snap != nil {
				engine.RestoreState(convertHealth(snap.Health), convertSticky(snap.Sticky), convertStats(snap.Stats))
				logger.Info("state hydrated from redis",
					"health", len(snap.Health), "sticky", len(snap.Sticky), "stats", len(snap.Stats))
			}
			flusher.Run(5*time.Second, func() *persist.Snapshot {
				h, s, st := engine.StateSnapshot()
				return &persist.Snapshot{
					Health: convertHealthBack(h),
					Sticky: convertStickyBack(s),
					Stats:  convertStatsBack(st),
				}
			})
			defer flusher.Stop()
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
