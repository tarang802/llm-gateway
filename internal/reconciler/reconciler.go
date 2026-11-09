// Package reconciler repairs what a crash leaves behind: reservations that
// were never settled are expired (charged at their full reserved amount), and
// missing Redis budget counters are rebuilt from the ledger.
package reconciler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/metrics"
)

// lockKey is the Postgres advisory lock that lets one reconciler instance run
// at a time. It sits beside the migration (7243001) and rebuild (7243002) keys.
const lockKey int64 = 7243003

// Reconciler expires stale reservations and reloads Redis counters.
type Reconciler struct {
	store *ledger.Store
	mgr   *budget.Manager
	every time.Duration
	now   func() time.Time
	log   *slog.Logger
	met   *metrics.Metrics
}

// SetMetrics makes the reconciler count expired micro-USD; nil disables it.
func (r *Reconciler) SetMetrics(m *metrics.Metrics) { r.met = m }

// New returns a Reconciler that Run drives every `every`. now supplies the
// clock used to decide which reservations are stale.
func New(store *ledger.Store, mgr *budget.Manager, every time.Duration, now func() time.Time) *Reconciler {
	return &Reconciler{store: store, mgr: mgr, every: every, now: now, log: slog.Default()}
}

// RunOnce expires every reservation past its expiry, then rebuilds the Redis
// counters if they are missing. Expired rows were charged at their reserved
// amount when reserved, so Redis is not refunded. It returns the number of
// rows expired, or (0, nil) if another instance holds the lock. If the
// rebuild fails (Redis down) the error is returned after the expiry committed.
func (r *Reconciler) RunOnce(ctx context.Context) (int, error) {
	conn, err := r.store.Pool().Acquire(ctx)
	if err != nil {
		return 0, fmt.Errorf("reconciler: acquire connection: %w", err)
	}
	var got bool
	if err := conn.QueryRow(ctx, `select pg_try_advisory_lock($1)`, lockKey).Scan(&got); err != nil {
		conn.Hijack().Close(context.Background())
		return 0, fmt.Errorf("reconciler: take lock: %w", err)
	}
	if !got {
		conn.Release()
		return 0, nil
	}
	defer func() {
		// If the unlock cannot be confirmed, closing the connection ends the
		// session and with it the lock.
		if _, err := conn.Exec(context.Background(), `select pg_advisory_unlock($1)`, lockKey); err != nil {
			conn.Hijack().Close(context.Background())
			return
		}
		conn.Release()
	}()

	rows, err := r.store.On(conn).ExpireStale(ctx, r.now())
	if err != nil {
		return 0, fmt.Errorf("reconciler: expire stale: %w", err)
	}
	if len(rows) > 0 {
		var total int64
		for _, row := range rows {
			total += row.Reserved
		}
		r.met.Budget("expired", total)
		r.log.Info("reconciler: expired stale reservations", "count", len(rows), "micro_usd", total)
	}
	if err := r.mgr.EnsureLoaded(ctx); err != nil {
		return len(rows), fmt.Errorf("reconciler: ensure counters loaded: %w", err)
	}
	return len(rows), nil
}

// Run calls RunOnce immediately and then every interval until ctx is done.
// Failures are logged and retried on the next tick.
func (r *Reconciler) Run(ctx context.Context) {
	t := time.NewTicker(r.every)
	defer t.Stop()
	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.log.Error("reconciler: run failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
