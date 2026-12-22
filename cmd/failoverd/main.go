package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Syuam/failover-gw/internal/config"
	"github.com/Syuam/failover-gw/internal/failover"
	"github.com/Syuam/failover-gw/internal/metrics"
	"github.com/Syuam/failover-gw/internal/persist"
	"github.com/Syuam/failover-gw/internal/quality"

	"github.com/Syuam/failover-gw/internal/version"
)

func main() {
	configPath := flag.String("config", envOr("GATEWAY_CONFIG", "config.yaml"), "path to config.yaml")
	dbPath := flag.String("db", envOr("GATEWAY_DB", "failover-gw.db"), "local SQLite key database")
	migrate := flag.Bool("import-redis-keys", false, "import disabled legacy keys into a new DB and exit")
	listen := flag.String("listen", "", "override listen address")
	check := flag.Bool("check", false, "validate the config and exit")
	showVersion := flag.Bool("version", false, "print version and exit")
	socket := flag.String("reload-socket", "", "private Unix socket for synchronous config reload")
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

	// Optional live sharing of successful routes, without sharing health.
	if addr := os.Getenv("STICKY_REDIS_ADDR"); addr != "" {
		dir := os.Getenv("CREDENTIALS_DIRECTORY")
		password, readErr := os.ReadFile(filepath.Join(dir, "sticky-password"))
		if dir == "" || readErr != nil || len(password) == 0 {
			logger.Error("missing sticky-password credential")
			os.Exit(1)
		}
		homes := persist.NewRedisHomes(addr, string(password))
		defer homes.Close()
		engine.SetHomeStore(homes)
		logger.Info("shared Redis session routing enabled", "ttl", cfg.StickyTTL.D())
	}
	db, err := persist.OpenSQLite(*dbPath)
	if err != nil {
		logger.Error("open key database failed", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	var legacy func() ([]failover.APIKey, error)
	if *migrate && cfg.RedisURL == "" {
		logger.Error("migration requires redis_url")
		os.Exit(1)
	}
	if cfg.RedisURL != "" {
		rc, err := persist.Dial(cfg.RedisURL)
		if err != nil {
			if *migrate {
				logger.Error("cannot migrate: redis unavailable")
				os.Exit(1)
			}
			logger.Warn("redis unavailable, runtime statistics will be memory-only")
		} else {
			defer rc.Close()
			store := persist.NewStore(rc, "failover-gw")
			if *migrate {
				legacy = store.LegacyKeys
			} else {
				engine.SetStateWriter(persist.NewWriter(store, logger))
				engine.HydrateFrom(store)
			}
		}
	}
	if err = db.Initialize(legacy); err == nil {
		err = engine.UseKeyDB(db)
	}
	if err != nil {
		logger.Error("initialize key database failed", "err", err)
		os.Exit(1)
	}
	count := len(engine.Keys().List())
	logger.Info("SQLite keys loaded", "path", *dbPath, "count", count)
	if *migrate {
		logger.Warn("imported keys disabled: review model restrictions before enabling")
		return
	}
	if count > 0 && cfg.MasterKey == "" {
		logger.Error("master_key required with stored API keys")
		os.Exit(1)
	}

	if err := engine.LoadWindows(*dbPath + ".windows.json"); err != nil {
		logger.Error("load timeout policy failed", "err", err)
		os.Exit(1)
	}
	audit, err := quality.Open(*dbPath + ".quality.sqlite")
	if err != nil {
		logger.Error("quality audit unavailable; continuing routing", "err", err)
	} else {
		defer audit.Close()
		engine.SetAudit(audit)
	}
	if cfg.StatusOrRefusedOnly {
		closeArchive, err := engine.OpenErrorArchive(*dbPath + ".errors.sqlite")
		if err != nil {
			logger.Error("cannot open private upstream error archive", "err", err)
			os.Exit(1)
		}
		defer closeArchive()
	}
	live := &gateway{reg: reg, listenOverride: *listen}
	live.install(cfg, engine)
	if *socket != "" {
		control, err := live.control(*socket)
		if err != nil {
			logger.Error("reload socket failed", "err", err)
			os.Exit(1)
		}
		defer control.Close()
	}
	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           live,
		ReadHeaderTimeout: 10 * time.Second,
	}

	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		logger.Error("listen failed", "err", err)
		os.Exit(1)
	}
	go func() {
		logger.Info("failover-gw listening",
			"addr", listener.Addr().String(), "upstreams", len(cfg.Upstreams),
			"models", len(cfg.Models), "window", cfg.Window.D())
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
watch:
	for {
		select {
		case <-stop:
			break watch
		case <-ticker.C:
			live.current.Load().engine.CheckWindows()
			live.current.Load().engine.PruneErrors()
		}
	}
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
