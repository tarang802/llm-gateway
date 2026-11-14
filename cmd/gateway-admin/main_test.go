//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

func newApp(t *testing.T) (app, *ledger.Store, *bytes.Buffer) {
	t.Helper()
	store := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	out := &bytes.Buffer{}
	return app{store: store, redis: func() (*redis.Client, error) { return rdb, nil }, out: out}, store, out
}

func tenantByKey(t *testing.T, s *ledger.Store, key string) (ledger.Tenant, error) {
	t.Helper()
	return s.TenantByKeyHash(context.Background(), ledger.HashKey(key))
}

func TestCreateTenantPrintsWorkingKey(t *testing.T) {
	a, store, out := newApp(t)
	if err := a.run(context.Background(), []string{"create-tenant", "-id", "acme", "-budget", "5000", "-rpm", "120"}); err != nil {
		t.Fatal(err)
	}
	key := strings.TrimSpace(out.String())
	tn, err := tenantByKey(t, store, key)
	if err != nil || tn.ID != "acme" || tn.BudgetMicroUSD != 5000 || tn.RPMLimit != 120 {
		t.Fatalf("tenant = %+v, err %v", tn, err)
	}
}

func TestSetBudgetCommand(t *testing.T) {
	a, store, out := newApp(t)
	ctx := context.Background()
	if err := a.run(ctx, []string{"create-tenant", "-id", "acme", "-budget", "5000"}); err != nil {
		t.Fatal(err)
	}
	key := strings.TrimSpace(out.String())
	if err := a.run(ctx, []string{"set-budget", "-id", "acme", "-budget", "9000"}); err != nil {
		t.Fatal(err)
	}
	if tn, err := tenantByKey(t, store, key); err != nil || tn.BudgetMicroUSD != 9000 {
		t.Fatalf("tenant = %+v, err %v", tn, err)
	}
	if err := a.run(ctx, []string{"set-budget", "-id", "nobody", "-budget", "1"}); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("unknown tenant: err = %v", err)
	}
}

func TestRotateKeyCommand(t *testing.T) {
	a, store, out := newApp(t)
	ctx := context.Background()
	if err := a.run(ctx, []string{"create-tenant", "-id", "acme", "-budget", "5000"}); err != nil {
		t.Fatal(err)
	}
	oldKey := strings.TrimSpace(out.String())
	out.Reset()
	if err := a.run(ctx, []string{"rotate-key", "-id", "acme"}); err != nil {
		t.Fatal(err)
	}
	newKey := strings.TrimSpace(out.String())
	if newKey == oldKey || !strings.HasPrefix(newKey, "sk-") {
		t.Fatalf("new key %q", newKey)
	}
	if _, err := tenantByKey(t, store, oldKey); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("old key still resolves: %v", err)
	}
	if tn, err := tenantByKey(t, store, newKey); err != nil || tn.ID != "acme" || tn.BudgetMicroUSD != 5000 {
		t.Fatalf("tenant = %+v, err %v", tn, err)
	}
	if err := a.run(ctx, []string{"rotate-key", "-id", "nobody"}); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("unknown tenant: err = %v", err)
	}
}

func TestBadArguments(t *testing.T) {
	a, _, _ := newApp(t)
	for _, args := range [][]string{
		nil,
		{"frobnicate"},
		{"create-tenant"},
		{"create-tenant", "-id", "x", "-budget", "-5"},
		{"create-tenant", "-id", "x", "-rpm", "0"},
		{"set-budget", "-id", "x"},
		{"set-budget", "-id", "x", "-budget", "-1"},
		{"set-budget", "-budget", "5"},
		{"rotate-key"},
	} {
		if err := a.run(context.Background(), args); !errors.Is(err, errUsage) {
			t.Errorf("%v: err = %v, want errUsage", args, err)
		}
	}
}
