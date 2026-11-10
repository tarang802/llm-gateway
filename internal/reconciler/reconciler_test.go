//go:build integration

package reconciler_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/reconciler"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

func redisBudget(t *testing.T, rdb *redis.Client, tenant string) int64 {
	t.Helper()
	v, err := rdb.Get(context.Background(), "budget:"+tenant).Int64()
	if err != nil {
		t.Fatalf("GET budget:%s: %v", tenant, err)
	}
	return v
}

func remaining(t *testing.T, s *ledger.Store, tenant string) int64 {
	t.Helper()
	rem, err := s.Remaining(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rem[tenant]
}

type dbRow struct {
	status  string
	settled int64
}

func rowOf(t *testing.T, s *ledger.Store, id uuid.UUID) dbRow {
	t.Helper()
	var r dbRow
	err := s.Pool().QueryRow(context.Background(),
		`select status, coalesce(settled_micro_usd, 0) from ledger where request_id = $1`, id).Scan(&r.status, &r.settled)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestCrashBetweenReserveAndSettle(t *testing.T) {
	ctx := context.Background()
	store, rdb := testenv.Postgres(t), testenv.Redis(t)
	tn, _ := testenv.Tenant(t, store, 1_000_000, 100)
	mgr := budget.NewManager(store, rdb, 50*time.Millisecond, true)

	id := uuid.New()
	res, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: id, TenantID: tn.ID, Amount: 300_000})
	if err != nil {
		t.Fatal(err)
	}
	// The "crashed" gateway never settles. A fresh reconciler runs later.
	future := time.Now().Add(time.Hour)
	rc := reconciler.New(store, budget.NewManager(store, rdb, time.Minute, true), time.Second, func() time.Time { return future })
	n, err := rc.RunOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("RunOnce = (%d, %v), want (1, nil)", n, err)
	}
	if r := rowOf(t, store, id); r.status != "expired" || r.settled != 300_000 {
		t.Fatalf("row = %+v, want expired settled 300000", r)
	}
	want := remaining(t, store, tn.ID)
	if want != 700_000 || redisBudget(t, rdb, tn.ID) != want {
		t.Fatalf("remaining=%d redis=%d, want both 700000", want, redisBudget(t, rdb, tn.ID))
	}

	// The gateway was only slow, not crashed: its late settle corrects the
	// expired row and refunds the unused part, keeping Redis and the ledger
	// equal.
	settled, err := mgr.Settle(ctx, res, 100_000, "p")
	if err != nil || settled != 100_000 {
		t.Fatalf("late Settle = (%d, %v), want (100000, nil)", settled, err)
	}
	if r := rowOf(t, store, id); r.status != "settled" || r.settled != 100_000 {
		t.Fatalf("row after late settle = %+v", r)
	}
	want = remaining(t, store, tn.ID)
	if want != 900_000 || redisBudget(t, rdb, tn.ID) != want {
		t.Fatalf("remaining=%d redis=%d, want both 900000", want, redisBudget(t, rdb, tn.ID))
	}
	if mgr.LateSettleCount() != 1 {
		t.Fatalf("LateSettleCount = %d, want 1", mgr.LateSettleCount())
	}
	// Settling twice, or releasing a settled row, changes nothing.
	if _, err := mgr.Settle(ctx, res, 50_000, "p"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("second Settle err = %v, want ErrNotReserved", err)
	}
	if err := mgr.Release(ctx, res); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("Release after settle err = %v, want ErrNotReserved", err)
	}
	if got := redisBudget(t, rdb, tn.ID); got != want || remaining(t, store, tn.ID) != want {
		t.Fatalf("redis=%d, want %d unchanged", got, want)
	}

	// A late release of an expired reservation returns all of it.
	res2, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: uuid.New(), TenantID: tn.ID, Amount: 200_000})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rc.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("RunOnce = (%d, %v), want (1, nil)", n, err)
	}
	if got := remaining(t, store, tn.ID); got != 700_000 || redisBudget(t, rdb, tn.ID) != got {
		t.Fatalf("after expiry remaining=%d redis=%d, want both 700000", got, redisBudget(t, rdb, tn.ID))
	}
	if err := mgr.Release(ctx, res2); err != nil {
		t.Fatalf("late Release: %v", err)
	}
	if got := remaining(t, store, tn.ID); got != 900_000 || redisBudget(t, rdb, tn.ID) != got {
		t.Fatalf("after late release remaining=%d redis=%d, want both 900000", got, redisBudget(t, rdb, tn.ID))
	}
	if mgr.LateSettleCount() != 2 {
		t.Fatalf("LateSettleCount = %d, want 2", mgr.LateSettleCount())
	}

	// Nothing left to expire.
	if n, err := rc.RunOnce(ctx); err != nil || n != 0 {
		t.Fatalf("second RunOnce = (%d, %v), want (0, nil)", n, err)
	}
}

func TestRebuildAfterRedisFlush(t *testing.T) {
	ctx := context.Background()
	store, rdb := testenv.Postgres(t), testenv.Redis(t)
	a, _ := testenv.Tenant(t, store, 1_000_000, 100)
	b, _ := testenv.Tenant(t, store, 500_000, 100)
	mgr := budget.NewManager(store, rdb, time.Minute, true)
	res, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: uuid.New(), TenantID: a.ID, Amount: 200_000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Settle(ctx, res, 120_000, "p"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	rc := reconciler.New(store, mgr, time.Second, time.Now)
	if _, err := rc.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if got := redisBudget(t, rdb, a.ID); got != 880_000 || got != remaining(t, store, a.ID) {
		t.Fatalf("tenant a redis = %d, want 880000", got)
	}
	if got := redisBudget(t, rdb, b.ID); got != 500_000 {
		t.Fatalf("tenant b redis = %d, want 500000", got)
	}
}

func TestOnlyOneInstanceRuns(t *testing.T) {
	ctx := context.Background()
	store, rdb := testenv.Postgres(t), testenv.Redis(t)
	tn, _ := testenv.Tenant(t, store, 10_000_000, 100)
	mgr := budget.NewManager(store, rdb, time.Millisecond, true)
	const N = 40
	for i := 0; i < N; i++ {
		if _, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: uuid.New(), TenantID: tn.ID, Amount: 1000}); err != nil {
			t.Fatal(err)
		}
	}
	future := func() time.Time { return time.Now().Add(time.Hour) }
	r1 := reconciler.New(store, budget.NewManager(store, rdb, time.Minute, true), time.Second, future)
	r2 := reconciler.New(store, budget.NewManager(store, rdb, time.Minute, true), time.Second, future)

	var wg sync.WaitGroup
	counts := make([]int, 2)
	errs := make([]error, 2)
	start := make(chan struct{})
	for i, r := range []*reconciler.Reconciler{r1, r2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			counts[i], errs[i] = r.RunOnce(ctx)
		}()
	}
	close(start)
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if counts[0]+counts[1] != N {
		t.Fatalf("expired %d + %d, want total %d", counts[0], counts[1], N)
	}
	var expired int
	if err := store.Pool().QueryRow(ctx, `select count(*) from ledger where status = 'expired'`).Scan(&expired); err != nil || expired != N {
		t.Fatalf("expired rows = %d (%v), want %d", expired, err, N)
	}
	if got := redisBudget(t, rdb, tn.ID); got != remaining(t, store, tn.ID) {
		t.Fatalf("redis = %d, postgres = %d", got, remaining(t, store, tn.ID))
	}
}

func TestRunTicksAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store, rdb := testenv.Postgres(t), testenv.Redis(t)
	tn, _ := testenv.Tenant(t, store, 1_000_000, 100)
	mgr := budget.NewManager(store, rdb, time.Millisecond, true)
	id := uuid.New()
	if _, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: id, TenantID: tn.ID, Amount: 1000}); err != nil {
		t.Fatal(err)
	}
	rc := reconciler.New(store, mgr, 20*time.Millisecond, func() time.Time { return time.Now().Add(time.Hour) })
	done := make(chan struct{})
	go func() { rc.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for rowOf(t, store, id).status != "expired" {
		if time.Now().After(deadline) {
			t.Fatal("Run never expired the row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after ctx cancel")
	}
}

func TestRedisKilledAndRestarted(t *testing.T) {
	ctx := context.Background()
	store := testenv.Postgres(t)
	_ = testenv.Redis(t) // flush the shared DB
	toxi := testenv.Toxiproxy(t)
	tn, _ := testenv.Tenant(t, store, 1_000_000, 100)

	addr := os.Getenv("TOXIPROXY_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:26379"
	}
	proxied := testenv.RedisVia(t, addr)
	mgr := budget.NewManager(store, proxied, time.Minute, true)
	rc := reconciler.New(store, mgr, time.Second, time.Now)
	if _, err := rc.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}

	toxi.Disable("redis")
	_, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: uuid.New(), TenantID: tn.ID, Amount: 1000})
	if !errors.Is(err, budget.ErrUnavailable) {
		t.Fatalf("Reserve with Redis cut = %v, want ErrUnavailable", err)
	}

	toxi.Enable("redis")
	var res *budget.Reservation
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err = mgr.Reserve(ctx, budget.ReserveReq{RequestID: uuid.New(), TenantID: tn.ID, Amount: 5000})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Reserve after restore: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := mgr.Settle(ctx, res, 3000, "p"); err != nil {
		t.Fatal(err)
	}
	if got := redisBudget(t, proxied, tn.ID); got != 997_000 || got != remaining(t, store, tn.ID) {
		t.Fatalf("redis = %d, want 997000 equal to postgres", got)
	}
}

func TestSkipsWhenLockHeld(t *testing.T) {
	ctx := context.Background()
	store, rdb := testenv.Postgres(t), testenv.Redis(t)
	tn, _ := testenv.Tenant(t, store, 1_000_000, 100)
	mgr := budget.NewManager(store, rdb, time.Millisecond, true)
	id := uuid.New()
	if _, err := mgr.Reserve(ctx, budget.ReserveReq{RequestID: id, TenantID: tn.ID, Amount: 1000}); err != nil {
		t.Fatal(err)
	}
	holder, err := store.Pool().Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `select pg_advisory_lock(7243003)`); err != nil {
		t.Fatal(err)
	}
	rc := reconciler.New(store, mgr, time.Second, func() time.Time { return time.Now().Add(time.Hour) })
	if n, err := rc.RunOnce(ctx); err != nil || n != 0 {
		t.Fatalf("RunOnce with lock held = (%d, %v), want (0, nil)", n, err)
	}
	if r := rowOf(t, store, id); r.status != "reserved" {
		t.Fatalf("row status = %s, want reserved (run skipped)", r.status)
	}
	if _, err := holder.Exec(ctx, `select pg_advisory_unlock(7243003)`); err != nil {
		t.Fatal(err)
	}
	holder.Release()
	if n, err := rc.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("RunOnce after unlock = (%d, %v), want (1, nil)", n, err)
	}
}
