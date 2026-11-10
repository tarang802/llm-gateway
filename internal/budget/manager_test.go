//go:build integration

package budget_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/testenv"
)

type env struct {
	store *ledger.Store
	rdb   *redis.Client
	m     *budget.Manager
}

func newEnv(t *testing.T, reservationOn bool) env {
	t.Helper()
	store := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	return env{store, rdb, budget.NewManager(store, rdb, 2*time.Minute, reservationOn)}
}

func (e env) redisBudget(t *testing.T, tenant string) int64 {
	t.Helper()
	v, err := e.rdb.Get(context.Background(), "budget:"+tenant).Int64()
	if err != nil {
		t.Fatalf("GET budget:%s: %v", tenant, err)
	}
	return v
}

func (e env) remaining(t *testing.T, tenant string) int64 {
	t.Helper()
	rem, err := e.store.Remaining(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rem[tenant]
}

// consistent asserts Redis equals the Postgres-derived remaining budget.
func (e env) consistent(t *testing.T, tenant string, want int64) {
	t.Helper()
	if got := e.redisBudget(t, tenant); got != want {
		t.Fatalf("redis budget = %d, want %d", got, want)
	}
	if got := e.remaining(t, tenant); got != want {
		t.Fatalf("postgres remaining = %d, want %d", got, want)
	}
}

func (e env) rowCount(t *testing.T) int {
	t.Helper()
	var n int
	if err := e.store.Pool().QueryRow(context.Background(), `select count(*) from ledger`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (e env) row(t *testing.T, id uuid.UUID) (status string, reserved int64, settled *int64) {
	t.Helper()
	err := e.store.Pool().QueryRow(context.Background(),
		`select status, reserved_micro_usd, settled_micro_usd from ledger where request_id = $1`, id).
		Scan(&status, &reserved, &settled)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func req(tenant, key string, amount int64) budget.ReserveReq {
	return budget.ReserveReq{RequestID: uuid.New(), TenantID: tenant, IdempotencyKey: key, Amount: amount}
}

func TestReserveInsufficient(t *testing.T) {
	e := newEnv(t, true)
	tn, _ := testenv.Tenant(t, e.store, 100, 60)
	_, err := e.m.Reserve(context.Background(), req(tn.ID, "", 150))
	if !errors.Is(err, budget.ErrInsufficient) {
		t.Fatalf("err = %v, want ErrInsufficient", err)
	}
	if n := e.rowCount(t); n != 0 {
		t.Fatalf("%d ledger rows left behind by a rejected reservation, want 0", n)
	}
	e.consistent(t, tn.ID, 100)

	// Exactly the remaining amount is admitted.
	if _, err := e.m.Reserve(context.Background(), req(tn.ID, "", 100)); err != nil {
		t.Fatalf("reserve 100 of 100: %v", err)
	}
	e.consistent(t, tn.ID, 0)
}

func TestSettleRefundsDifference(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r, err := e.m.Reserve(ctx, req(tn.ID, "k1", 300))
	if err != nil {
		t.Fatal(err)
	}
	e.consistent(t, tn.ID, 700)
	if st, res, _ := e.row(t, r.RequestID); st != "reserved" || res != 300 {
		t.Fatalf("row = %s/%d, want reserved/300", st, res)
	}
	settled, err := e.m.Settle(ctx, r, 120, "fast-a")
	if err != nil || settled != 120 {
		t.Fatalf("settle = %d, %v; want 120", settled, err)
	}
	e.consistent(t, tn.ID, 880)
	if st, _, s := e.row(t, r.RequestID); st != "settled" || s == nil || *s != 120 {
		t.Fatalf("row status %s settled %v, want settled 120", st, s)
	}
	// A second settle of the same reservation changes nothing.
	if _, err := e.m.Settle(ctx, r, 120, "fast-a"); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("second settle err = %v, want ErrNotReserved", err)
	}
	e.consistent(t, tn.ID, 880)
	if n := e.m.OverReserveCount(); n != 0 {
		t.Fatalf("over-reserve count = %d, want 0", n)
	}
}

func TestSettleCapsAtReserved(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r, err := e.m.Reserve(ctx, req(tn.ID, "", 300))
	if err != nil {
		t.Fatal(err)
	}
	settled, err := e.m.Settle(ctx, r, 450, "fast-a")
	if err != nil || settled != 300 {
		t.Fatalf("settle = %d, %v; want 300 (capped)", settled, err)
	}
	if n := e.m.OverReserveCount(); n != 1 {
		t.Fatalf("over-reserve count = %d, want 1", n)
	}
	e.consistent(t, tn.ID, 700)
}

func TestReleaseReturnsAll(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r, err := e.m.Reserve(ctx, req(tn.ID, "", 300))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.m.Release(ctx, r); err != nil {
		t.Fatal(err)
	}
	e.consistent(t, tn.ID, 1000)
	if st, _, _ := e.row(t, r.RequestID); st != "released" {
		t.Fatalf("row status %s, want released", st)
	}
	if err := e.m.Release(ctx, r); !errors.Is(err, ledger.ErrNotReserved) {
		t.Fatalf("second release err = %v, want ErrNotReserved", err)
	}
	e.consistent(t, tn.ID, 1000)
}

func TestReserveDuplicateKey(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	first, err := e.m.Reserve(ctx, req(tn.ID, "same", 300))
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.m.Reserve(ctx, req(tn.ID, "same", 300))
	var dup *ledger.ErrDuplicate
	if !errors.As(err, &dup) || dup.Existing.RequestID != first.RequestID || dup.Existing.Status != "reserved" {
		t.Fatalf("err = %v, want *ErrDuplicate for %s", err, first.RequestID)
	}
	e.consistent(t, tn.ID, 700) // the duplicate reserved nothing
}

func TestReserveRebuildsFromLedger(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r1, err := e.m.Reserve(ctx, req(tn.ID, "", 300))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Settle(ctx, r1, 100, "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 200)); err != nil { // stays open
		t.Fatal(err)
	}
	// Redis restarts empty: the next reservation rebuilds from Postgres first.
	if err := e.rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 50)); err != nil {
		t.Fatalf("reserve after flush: %v", err)
	}
	e.consistent(t, tn.ID, 1000-100-200-50)
	if n, _ := e.rdb.Exists(ctx, "budget:gen").Result(); n != 1 {
		t.Fatal("budget:gen not set by the rebuild")
	}
}

func TestEnsureLoadedSetsEveryTenant(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	a, _ := testenv.Tenant(t, e.store, 500, 60)
	b, _ := testenv.Tenant(t, e.store, 700, 60)
	if err := e.m.EnsureLoaded(ctx); err != nil {
		t.Fatal(err)
	}
	e.consistent(t, a.ID, 500)
	e.consistent(t, b.ID, 700)
	// Present generation: a second call must not overwrite live counters.
	if err := e.rdb.Set(ctx, "budget:"+a.ID, 123, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := e.m.EnsureLoaded(ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.redisBudget(t, a.ID); got != 123 {
		t.Fatalf("EnsureLoaded overwrote a loaded key: %d", got)
	}
}

func TestTenantCreatedAfterLoad(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	if err := e.m.EnsureLoaded(ctx); err != nil {
		t.Fatal(err)
	}
	tn, _ := testenv.Tenant(t, e.store, 400, 60) // no budget:{tenant} key yet
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 100)); err != nil {
		t.Fatalf("reserve for a tenant created after the rebuild: %v", err)
	}
	e.consistent(t, tn.ID, 300)
}

func TestExtend(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r, err := e.m.Reserve(ctx, req(tn.ID, "", 300))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.m.Extend(ctx, r, 200); err != nil {
		t.Fatal(err)
	}
	if r.Amount != 500 {
		t.Fatalf("reservation amount = %d, want 500", r.Amount)
	}
	e.consistent(t, tn.ID, 500)
	if err := e.m.Extend(ctx, r, 600); !errors.Is(err, budget.ErrInsufficient) {
		t.Fatalf("extend beyond budget err = %v, want ErrInsufficient", err)
	}
	if _, res, _ := e.row(t, r.RequestID); res != 500 || r.Amount != 500 {
		t.Fatalf("failed extend changed the reservation: row %d, r %d", res, r.Amount)
	}
	e.consistent(t, tn.ID, 500)
	if _, err := e.m.Settle(ctx, r, 450, "x"); err != nil {
		t.Fatal(err)
	}
	e.consistent(t, tn.ID, 550)
	if n := e.m.OverReserveCount(); n != 0 {
		t.Fatalf("over-reserve count = %d after an extended settle within bounds", n)
	}
}

func TestRedisDownFailsClosed(t *testing.T) {
	store := testenv.Postgres(t)
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	defer dead.Close()
	m := budget.NewManager(store, dead, time.Minute, true)
	tn, _ := testenv.Tenant(t, store, 1000, 60)
	if _, err := m.Reserve(context.Background(), req(tn.ID, "", 10)); !errors.Is(err, budget.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	var n int
	if err := store.Pool().QueryRow(context.Background(), `select count(*) from ledger`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("rows = %d, %v; want 0", n, err)
	}
}

func TestReservationOff(t *testing.T) {
	e := newEnv(t, false)
	ctx := context.Background()
	tn, _ := testenv.Tenant(t, e.store, 1000, 60)
	r, err := e.m.Reserve(ctx, req(tn.ID, "k", 900))
	if err != nil {
		t.Fatal(err)
	}
	if got := e.redisBudget(t, tn.ID); got != 1000 {
		t.Fatalf("reserve with reservation off decremented redis: %d", got)
	}
	if st, res, _ := e.row(t, r.RequestID); st != "reserved" || res != 900 {
		t.Fatalf("row %s/%d, want reserved/900 (rows still exist when off)", st, res)
	}
	// Check-then-spend: another large request still passes the check.
	r2, err := e.m.Reserve(ctx, req(tn.ID, "", 900))
	if err != nil {
		t.Fatalf("second reserve with reservation off: %v", err)
	}
	if _, err := e.m.Settle(ctx, r, 800, "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.Settle(ctx, r2, 800, "x"); err != nil {
		t.Fatal(err)
	}
	if got := e.redisBudget(t, tn.ID); got != 1000-1600 {
		t.Fatalf("redis = %d, want -600 (overshoot)", got)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "", 1)); !errors.Is(err, budget.ErrInsufficient) {
		t.Fatalf("reserve at <= 0 remaining err = %v, want ErrInsufficient", err)
	}
	if _, err := e.m.Reserve(ctx, req(tn.ID, "k", 1)); !errors.As(err, new(*ledger.ErrDuplicate)) {
		t.Fatalf("duplicate key with reservation off err = %v, want *ErrDuplicate", err)
	}
}

// TestRebuildUnderLoad wipes Redis repeatedly while reservations, settles and
// releases run concurrently. The rebuild lock must keep every rebuild's ledger
// snapshot consistent with the Redis adjustments around it, so at the end
// Redis equals the ledger and settled spend is within budget.
func TestRebuildUnderLoad(t *testing.T) {
	e := newEnv(t, true)
	ctx := context.Background()
	const budgetMicro = 20_000
	tn, _ := testenv.Tenant(t, e.store, budgetMicro, 60)

	stop := make(chan struct{})
	var flushes sync.WaitGroup
	flushes.Add(1)
	go func() {
		defer flushes.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(15 * time.Millisecond):
				_ = e.rdb.FlushDB(ctx).Err()
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				r, err := e.m.Reserve(ctx, req(tn.ID, "", 300))
				// A wipe can land again between the rebuild and the single
				// retry; failing closed then is the specified behavior.
				if errors.Is(err, budget.ErrInsufficient) || errors.Is(err, budget.ErrUnavailable) {
					continue
				}
				if err != nil {
					t.Errorf("reserve: %v", err)
					return
				}
				if (w+i)%4 == 0 {
					err = e.m.Release(ctx, r)
				} else {
					_, err = e.m.Settle(ctx, r, int64(100+(w*i)%200), "x")
				}
				if err != nil {
					t.Errorf("settle/release: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	flushes.Wait()

	if err := e.m.EnsureLoaded(ctx); err != nil { // the last flush may have won
		t.Fatal(err)
	}
	var settled int64
	if err := e.store.Pool().QueryRow(ctx, `select coalesce(sum(settled_micro_usd), 0)::bigint from ledger`).Scan(&settled); err != nil {
		t.Fatal(err)
	}
	t.Logf("settled %d of %d", settled, budgetMicro)
	if settled == 0 {
		t.Fatal("nothing settled: the test exercised nothing")
	}
	if settled > budgetMicro {
		t.Fatalf("settled %d exceeds budget %d", settled, budgetMicro)
	}
	e.consistent(t, tn.ID, budgetMicro-settled)
}

// A hung Redis must fail a reservation quickly and give its Postgres
// connection back, instead of holding the transaction for the client's 3 s
// read timeout while other requests queue for the pool.
func TestReserveFailsFastOnHungRedis(t *testing.T) {
	toxi := testenv.Toxiproxy(t)
	store := testenv.Postgres(t)
	_ = testenv.Redis(t) // flush
	rdb := testenv.RedisVia(t, testenv.ToxiproxyRedisAddr(t))
	m := budget.NewManager(store, rdb, time.Minute, true)
	tn, _ := testenv.Tenant(t, store, 1000, 60)
	ctx := context.Background()
	res, err := m.Reserve(ctx, req(tn.ID, "", 10)) // loads counters, warms the pool
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Release(ctx, res); err != nil {
		t.Fatal(err)
	}

	toxi.AddToxic("redis", "hang", "timeout", map[string]any{"timeout": 0})

	t0 := time.Now()
	if _, err := m.Reserve(ctx, req(tn.ID, "", 10)); !errors.Is(err, budget.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if el := time.Since(t0); el > time.Second {
		t.Fatalf("reserve failed after %v, want about 500ms", el)
	}
	if n := store.Pool().Stat().AcquiredConns(); n != 0 {
		t.Fatalf("%d Postgres connections still acquired", n)
	}
	var n int
	if err := store.Pool().QueryRow(ctx, `select count(*) from ledger where status = 'reserved'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("reserved rows = %d, %v; want 0 (rolled back)", n, err)
	}
}
