//go:build integration

package ledger_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

func row(tenant, key string, reserved int64, expires time.Time) ledger.Row {
	return ledger.Row{RequestID: uuid.New(), TenantID: tenant, IdempotencyKey: key,
		Reserved: reserved, ExpiresAt: expires}
}

func mustTenant(t *testing.T, s *ledger.Store, id string, budget int64) {
	t.Helper()
	if err := s.CreateTenant(context.Background(), ledger.Tenant{ID: id, BudgetMicroUSD: budget, RPMLimit: 60}, "key-"+id); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateIdempotent(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := s.Migrate(ctx); err != nil {
			t.Fatalf("migrate #%d: %v", i, err)
		}
	}
	n, err := s.AppliedMigrations(ctx)
	if err != nil || n != 1 {
		t.Fatalf("applied = %d, %v; want 1", n, err)
	}
}

func TestTenantByKeyHash(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 100)
	got, err := s.TenantByKeyHash(ctx, ledger.HashKey("key-acme"))
	if err != nil || got != (ledger.Tenant{ID: "acme", BudgetMicroUSD: 100, RPMLimit: 60}) {
		t.Fatalf("got %+v, %v", got, err)
	}
	if _, err := s.TenantByKeyHash(ctx, ledger.HashKey("other")); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestInsertDuplicateKey(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	mustTenant(t, s, "other", 1000)
	exp := time.Now().Add(time.Minute)

	first := row("acme", "idem-1", 10, exp)
	if err := s.InsertReserved(ctx, first); err != nil {
		t.Fatal(err)
	}
	err := s.InsertReserved(ctx, row("acme", "idem-1", 99, exp))
	var dup *ledger.ErrDuplicate
	if !errors.As(err, &dup) {
		t.Fatalf("err = %v, want *ErrDuplicate", err)
	}
	if dup.Existing.RequestID != first.RequestID || dup.Existing.Reserved != 10 || dup.Existing.Status != "reserved" {
		t.Fatalf("existing = %+v", dup.Existing)
	}
	// Same key under another tenant, and empty keys, never collide.
	if err := s.InsertReserved(ctx, row("other", "idem-1", 1, exp)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := s.InsertReserved(ctx, row("acme", "", 1, exp)); err != nil {
			t.Fatalf("empty key #%d: %v", i, err)
		}
	}
}

func TestSettleOnlyFromReserved(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	exp := time.Now().Add(time.Minute)

	a, b := row("acme", "", 50, exp), row("acme", "", 50, exp)
	for _, r := range []ledger.Row{a, b} {
		if err := s.InsertReserved(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Settle(ctx, a.RequestID, 30, "fast-a")
	if err != nil || got.Status != "settled" || got.Settled == nil || *got.Settled != 30 || got.Provider != "fast-a" {
		t.Fatalf("settle = %+v, %v", got, err)
	}
	if _, err := s.Settle(ctx, a.RequestID, 40, "x"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("second settle err = %v", err)
	}
	if _, err := s.Release(ctx, a.RequestID); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("release after settle err = %v", err)
	}
	rel, err := s.Release(ctx, b.RequestID)
	if err != nil || rel.Status != "released" {
		t.Fatalf("release = %+v, %v", rel, err)
	}
	if _, err := s.Settle(ctx, b.RequestID, 1, "x"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("settle after release err = %v", err)
	}
	if _, err := s.Settle(ctx, uuid.New(), 1, "x"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("settle unknown err = %v", err)
	}
}

func TestExpireStale(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	now := time.Now()
	stale := row("acme", "", 70, now.Add(-time.Second))
	fresh := row("acme", "", 20, now.Add(time.Minute))
	for _, r := range []ledger.Row{stale, fresh} {
		if err := s.InsertReserved(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ExpireStale(ctx, now)
	if err != nil || len(got) != 1 {
		t.Fatalf("expired = %+v, %v", got, err)
	}
	if got[0].RequestID != stale.RequestID || got[0].Status != "expired" || got[0].Settled == nil || *got[0].Settled != 70 {
		t.Fatalf("row = %+v", got[0])
	}
	again, err := s.ExpireStale(ctx, now)
	if err != nil || len(again) != 0 {
		t.Fatalf("second pass = %+v, %v", again, err)
	}
	// A late settle corrects an expired row and reports that it was expired.
	late, err := s.Settle(ctx, stale.RequestID, 1, "x")
	if err != nil || late.Status != "settled" || *late.Settled != 1 || late.PrevStatus != "expired" {
		t.Fatalf("late settle = %+v, %v", late, err)
	}
	if _, err := s.Settle(ctx, stale.RequestID, 2, "x"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("second settle err = %v", err)
	}
	// A late release of an expired row frees it.
	stale2 := row("acme", "", 30, now.Add(-time.Second))
	if err := s.InsertReserved(ctx, stale2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ExpireStale(ctx, now); err != nil {
		t.Fatal(err)
	}
	rel, err := s.Release(ctx, stale2.RequestID)
	if err != nil || rel.Status != "released" || rel.PrevStatus != "expired" || rel.Reserved != 30 {
		t.Fatalf("late release = %+v, %v", rel, err)
	}
	// A normal settle reports the reserved state it left.
	ok, err := s.Settle(ctx, fresh.RequestID, 5, "x")
	if err != nil || ok.PrevStatus != "reserved" {
		t.Fatalf("settle = %+v, %v", ok, err)
	}
}

func TestRemaining(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	mustTenant(t, s, "idle", 500)
	exp := time.Now().Add(time.Minute)

	settled, released, open := row("acme", "", 100, exp), row("acme", "", 200, exp), row("acme", "", 300, exp)
	stale := row("acme", "", 50, time.Now().Add(-time.Second))
	for _, r := range []ledger.Row{settled, released, open, stale} {
		if err := s.InsertReserved(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Settle(ctx, settled.RequestID, 60, "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Release(ctx, released.RequestID); err != nil {
		t.Fatal(err)
	}
	// stale is still reserved until swept, so it counts as reserved (50).
	got, err := s.Remaining(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got["acme"] != 1000-60-300-50 || got["idle"] != 500 {
		t.Fatalf("remaining = %v", got)
	}
	if _, err := s.ExpireStale(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Expired rows hold their full reservation, so nothing changes.
	got, err = s.Remaining(ctx)
	if err != nil || got["acme"] != 1000-60-300-50 {
		t.Fatalf("after expiry remaining = %v, %v", got, err)
	}
}

func TestInsertInTransactionDuplicate(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	exp := time.Now().Add(time.Minute)
	first := row("acme", "idem-tx", 10, exp)
	if err := s.InsertReserved(ctx, first); err != nil {
		t.Fatal(err)
	}

	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	err = s.On(tx).InsertReserved(ctx, row("acme", "idem-tx", 99, exp))
	if !errors.Is(err, ledger.ErrDuplicateKey) {
		t.Fatalf("err in tx = %v, want ErrDuplicateKey", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := s.ByIdempotencyKey(ctx, "acme", "idem-tx")
	if err != nil || got.RequestID != first.RequestID {
		t.Fatalf("ByIdempotencyKey = %+v, %v", got, err)
	}
	if _, err := s.ByIdempotencyKey(ctx, "acme", "nope"); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("missing key err = %v, want ErrNotFound", err)
	}

	// A committed insert through a view is visible.
	tx2, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r := row("acme", "idem-tx2", 5, exp)
	if err := s.On(tx2).InsertReserved(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ByIdempotencyKey(ctx, "acme", "idem-tx2"); err != nil || got.Reserved != 5 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestAddReserved(t *testing.T) {
	s := testenv.Postgres(t)
	ctx := context.Background()
	mustTenant(t, s, "acme", 1000)
	r := row("acme", "", 100, time.Now().Add(time.Minute))
	if err := s.InsertReserved(ctx, r); err != nil {
		t.Fatal(err)
	}
	got, err := s.AddReserved(ctx, r.RequestID, 50)
	if err != nil || got.Reserved != 150 || got.Status != "reserved" || got.Settled != nil {
		t.Fatalf("AddReserved = %+v, %v", got, err)
	}
	if _, err := s.Release(ctx, r.RequestID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddReserved(ctx, r.RequestID, 50); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("AddReserved after release err = %v, want ErrNotReserved", err)
	}
}
