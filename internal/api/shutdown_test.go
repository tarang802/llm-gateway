//go:build integration

package api_test

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/api"
	"github.com/tarang802/llm-gateway/internal/fakeprovider"
)

// A stream still running when the drain grace runs out is cancelled, and
// its handler settles the ledger row before Serve returns, so the stores
// can close right after.
func TestShutdownSettlesInFlightStream(t *testing.T) {
	e := newBudgetEnv(t, fakeprovider.Options{TokensPerSec: 5}, g1Budget, true, 1000)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	srv := &http.Server{Handler: e.h}
	served := make(chan error, 1)
	go func() { served <- api.Serve(ctx, srv, ln, 200*time.Millisecond) }()

	// 100 tokens at 5/s would take 20 s.
	body := strings.Replace(g1Body, `"max_tokens":10`, `"max_tokens":100`, 1)
	req, _ := http.NewRequest("POST", "http://"+ln.Addr().String()+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+e.key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if got := e.ledger(t); got.byStatus["reserved"] != 1 {
		t.Fatalf("before shutdown: %+v, want one reserved row", got)
	}

	start := time.Now()
	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Serve did not return")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
	got := e.ledger(t)
	if got.rows != 1 || got.byStatus["settled"] != 1 {
		t.Fatalf("after shutdown: %+v, want one settled row", got)
	}
	if got.settled <= 0 || got.settled >= 2910 {
		t.Fatalf("settled %d µ$, want the partial output's cost", got.settled)
	}
}
