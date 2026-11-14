package budget

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/ledger"
)

// SetBudget changes a tenant's budget to amount micro-USD and makes running
// gateways pick it up. It holds the exclusive rebuild lock, so no
// reservation, settle or release is in flight, updates the tenant row, and
// deletes the tenant's Redis counter; the next request reloads the counter
// from the ledger. If the delete fails the update is rolled back, so Redis
// never stays above the ledger. An unknown tenant is ledger.ErrNotFound.
func SetBudget(ctx context.Context, store *ledger.Store, rdb *redis.Client, tenant string, amount int64) error {
	if amount < 0 {
		return fmt.Errorf("budget: negative budget %d", amount)
	}
	tx, err := store.Pool().Begin(ctx)
	if err != nil {
		return unavailable(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, rebuildLockKey); err != nil {
		return unavailable(err)
	}
	if err := store.On(tx).SetBudget(ctx, tenant, amount); err != nil {
		return err
	}
	if err := rdb.Del(ctx, budgetKey(tenant)).Err(); err != nil {
		return unavailable(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return unavailable(err)
	}
	return nil
}
