package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/feixiao/Dolores/internal/api"
	"github.com/feixiao/Dolores/internal/config"
	"github.com/feixiao/Dolores/internal/conversation"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/storage/postgres"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to YAML configuration file")
	flag.Parse()

	logger := slog.New(observability.NewRedactingHandler(
		slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}),
	))
	metrics := observability.NewMetrics()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("load config failed", "path", *cfgPath, "err", err)
		os.Exit(1)
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var store memory.Store
	switch cfg.Postgres.Mode {
	case "postgres":
		connCtx, cancel := context.WithTimeout(rootCtx, cfg.Postgres.ConnectTimeout)
		pgStore, err := postgres.NewStore(
			connCtx,
			cfg.Postgres.DSN,
			cfg.Postgres.MaxConns,
			cfg.Postgres.MinConns,
			*cfg.Postgres.AutoMigrate,
		)
		cancel()
		if err != nil {
			logger.Error("postgres initialization failed", "err", err)
			os.Exit(1)
		}
		store = memory.NewResilientStore(pgStore, memory.ResilientConfig{
			Logger:  logger,
			Metrics: metrics,
		})
	case "memory":
		store = memory.NewMemStore()
		logger.Warn("running with in-memory store (postgres.mode=memory)")
	default:
		logger.Error("unsupported postgres.mode", "mode", cfg.Postgres.Mode)
		os.Exit(1)
	}
	defer store.Close()

	auth, err := api.NewHMACAuthenticator(cfg.Auth.TokenSigningSecret, cfg.Auth.AccessTokenTTL, cfg.Auth.APIKeys)
	if err != nil {
		logger.Error("authenticator init failed", "err", err)
		os.Exit(1)
	}

	minter := livekit.NewTokenMinter(cfg.LiveKit.APIKey, cfg.LiveKit.APISecret, cfg.LiveKit.TokenTTL)

	workerFn := conversation.EchoWorker
	if !cfg.Session.EchoMode {
		pcfg, err := conversation.PipelineConfigFromAppConfig(cfg)
		if err != nil {
			logger.Error("pipeline config failed", "err", err)
			os.Exit(1)
		}
		pcfg.Store = store
		pcfg.Metrics = metrics
		workerFn = conversation.NewPipelineWorker(pcfg)
	}
	agentMgr := conversation.NewAgentManager(
		cfg.LiveKit.URL,
		minter,
		store,
		cfg.Session.IdleTimeout,
		workerFn,
		logger,
	)

	apiSrv := api.NewServer(cfg, store, auth, minter, agentMgr, logger)
	apiSrv.SetMetrics(metrics)

	httpSrv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           apiSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if cfg.Server.TLSCertFile != "" && cfg.Server.TLSKeyFile != "" {
			logger.Info("dolores server listening (TLS)", "addr", cfg.Server.ListenAddr, "instance_id", cfg.Server.InstanceID)
			errCh <- httpSrv.ListenAndServeTLS(cfg.Server.TLSCertFile, cfg.Server.TLSKeyFile)
		} else {
			logger.Info("dolores server listening", "addr", cfg.Server.ListenAddr, "instance_id", cfg.Server.InstanceID)
			errCh <- httpSrv.ListenAndServe()
		}
	}()

	select {
	case <-rootCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "err", err)
		}
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer shutCancel()

	if err := httpSrv.Shutdown(shutCtx); err != nil {
		logger.Warn("http shutdown error", "err", err)
	}
	agentMgr.Shutdown(shutCtx)
	logger.Info("dolores server stopped")
}
