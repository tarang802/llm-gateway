//go:build integration

package budget

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

// TestRebuildCannotSplitSettle forces a Redis wipe and rebuild into the gap
// between a settle's ledger update and its refund. The rebuild must wait for
// the settle to finish; if it ran in the gap it would read the already-settled
// ledger and the refund would then be applied a second time on top.
func TestRebuildCannotSplitSettle(t *testing.T) {
	for _, op := range []string{"settle", "release"} {
		t.Run(op, func(t *testing.T) {
			store := testenv.Postgres(t)
			rdb := testenv.Redis(t)
			m := NewManager(store, rdb, time.Minute, true)
			ctx := context.Background()
			tn, _ := testenv.Tenant(t, store, 1000, 60)
			r, err := m.Reserve(ctx, ReserveReq{RequestID: uuid.New(), TenantID: tn.ID, Amount: 300})
			if err != nil {
				t.Fatal(err)
			}
			rebuilt := make(chan error, 1)
			m.afterLedgerUpdate = func() {
				if err := rdb.FlushDB(ctx).Err(); err != nil {
					t.Error(err)
				}
				go func() { rebuilt <- m.EnsureLoaded(ctx) }()
				time.Sleep(300 * time.Millisecond) // a rebuild not held off finishes here
			}
			want := int64(1000)
			if op == "settle" {
				if _, err := m.Settle(ctx, r, 100, "x"); err != nil {
					t.Fatal(err)
				}
				want = 900
			} else if err := m.Release(ctx, r); err != nil {
				t.Fatal(err)
			}
			if err := <-rebuilt; err != nil {
				t.Fatal(err)
			}
			got, err := rdb.Get(ctx, budgetKey(tn.ID)).Int64()
			if err != nil {
				t.Fatal(err)
			}
			rem, err := store.Remaining(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got != want || rem[tn.ID] != want {
				t.Fatalf("redis %d, ledger remaining %d, want both %d", got, rem[tn.ID], want)
			}
		})
	}
}
