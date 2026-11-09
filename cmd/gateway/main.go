// Command gateway serves the OpenAI-style streaming endpoint in front of the
// configured deployments.
package main

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
	"github.com/tarang802/llm-gateway/internal/proxy"
	"github.com/tarang802/llm-gateway/internal/retry"
	"github.com/tarang802/llm-gateway/internal/router"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("gateway failed", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	settings, err := config.FromEnv()
	if err != nil {
		return err
	}
	deployments, err := config.Load(settings.DeploymentsPath)
	if err != nil {
		return err
	}

	// No overall client timeout: streams are long-lived and bounded by the
	// per-stream first-byte and idle timeouts instead.
	client := upstream.NewClient(&http.Client{}, settings.FirstByteTimeout, settings.IdleTimeout)
	policy := router.Weighted
	if settings.Routing == "ewma" {
		policy = router.EWMA
	}
	rt := router.New(deployments, func() *breaker.Breaker { return breaker.New(breaker.Config{}, time.Now) },
		rand.New(rand.NewSource(time.Now().UnixNano())), policy)
	p := proxy.New(proxy.Deps{
		Client: client,
		Router: rt,
		Retry:  retry.NewBudget(settings.RetryRatio, settings.RetryFloor, 10*time.Second, time.Now),
	}, proxy.Options{ChanSize: settings.ChanSize})
	handler := api.NewServer(api.Deps{Proxy: p, Router: rt, AdminToken: settings.AdminToken, WriteTimeout: settings.WriteTimeout})

	srv := &http.Server{
		Addr:              settings.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errc := make(chan error, 1)
	go func() {
		log.Info("gateway listening", "addr", settings.ListenAddr, "deployments", len(deployments))
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
	}

	log.Info("shutting down")
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	return nil
}
