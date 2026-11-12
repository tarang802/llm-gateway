package main

import (
	"net/http"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
)

func TestHTTPServerTimeouts(t *testing.T) {
	srv := newHTTPServer(":0", http.NotFoundHandler())
	if srv.IdleTimeout <= 0 {
		t.Fatal("IdleTimeout unset: idle keep-alive connections are held forever")
	}
	if srv.ReadHeaderTimeout <= 0 {
		t.Fatal("ReadHeaderTimeout unset")
	}
	// A ReadTimeout would cancel streaming request contexts when it expires.
	if srv.ReadTimeout != 0 || srv.WriteTimeout != 0 {
		t.Fatalf("ReadTimeout=%v WriteTimeout=%v, want 0 for long streams", srv.ReadTimeout, srv.WriteTimeout)
	}
}

func TestBreakerConfigCarriesEverySetting(t *testing.T) {
	got := breakerConfig(config.Breaker{Window: 30 * time.Second, MinRequests: 20, FailureRatio: 0.8,
		Cooldown: 5 * time.Second, MaxCooldown: time.Minute, Probes: 1})
	want := breaker.Config{Window: 30 * time.Second, MinRequests: 20, FailureRatio: 0.8,
		Cooldown: 5 * time.Second, MaxCooldown: time.Minute, Probes: 1}
	if got != want {
		t.Fatalf("breakerConfig = %+v, want %+v", got, want)
	}
}
