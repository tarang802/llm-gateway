//go:build integration

package budget_test

import (
	"context"
	"errors"
	"testing"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

// TestSetBudgetAppliesToLiveCounter: a budget change reaches a tenant whose
// Redis counter is already loaded, and Redis stays equal to the ledger.
func TestSetBudgetAppliesToLiveCounter(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)

	r, err := e.m.Reserve(ctx, req(tn.ID, "", 600))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Settle(ctx, r, 500, "p"); err != nil {
		t.Fatal(err)
	}
	e.consistent(t, tn.ID, 500)
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 1200)); !errors.Is(err, budget.ErrInsufficient) {
		t.Fatalf("before top-up: err = %v, want ErrInsufficient", err)
	}

	if err := budget.SetBudget(ctx, e.store, e.rdb, tn.ID, 2000); err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 1200)); err != nil {
		t.Fatalf("after top-up: %v", err)
	}
	e.consistent(t, tn.ID, 2000-500-1200)

	// Lowering the budget below what is already spent refuses new work.
	if err := budget.SetBudget(ctx, e.store, e.rdb, tn.ID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 1)); !errors.Is(err, budget.ErrInsufficient) {
		t.Fatalf("after lowering: err = %v, want ErrInsufficient", err)
	}
	e.consistent(t, tn.ID, 100-500-1200)
}

func TestSetBudgetUnknownTenant(t *testing.T) {
	e := newEnv(t, true)
	err := budget.SetBudget(context.Background(), e.store, e.rdb, "nobody", 10)
	if !errors.Is(err, ledger.ErrNotFound) {
		t.Fatalf("err = %v, want ledger.ErrNotFound", err)
	}
}

func TestSetBudgetRejectsNegative(t *testing.T) {
	e := newEnv(t, true)
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	if err := budget.SetBudget(context.Background(), e.store, e.rdb, tn.ID, -1); err == nil {
		t.Fatal("negative budget accepted")
	}
	if got := e.remaining(t, tn.ID); got != 1000 {
		t.Fatalf("budget changed to %d", got)
	}
}
