package budget

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/ledger"
)

var (
	//go:embed reserve.lua
	reserveSrc string
	//go:embed check.lua
	checkSrc string
	//go:embed refund.lua
	refundSrc string

	reserveScript = redis.NewScript(reserveSrc)
	checkScript   = redis.NewScript(checkSrc)
	refundScript  = redis.NewScript(refundSrc)
)

const (
	genKey = "budget:gen"
	// rebuildLockKey is the Postgres advisory lock that orders a Redis rebuild
	// against every budget change. Reserve, Extend, Settle and Release hold it
	// shared; EnsureLoaded holds it exclusively, so the ledger snapshot it
	// copies into Redis never straddles a half-applied change. It is distinct
	// from the migration lock (7243001).
	rebuildLockKey int64 = 7243002
	// redisScriptTimeout bounds the admission script inside the reserve
	// transaction. It needs a client with ContextTimeoutEnabled.
	redisScriptTimeout = 500 * time.Millisecond
)

func budgetKey(tenant string) string { return "budget:" + tenant }

var (
	// ErrInsufficient means the tenant's remaining budget cannot cover the amount.
	ErrInsufficient = errors.New("budget: insufficient budget")
	// ErrUnavailable means Redis or Postgres could not be used. Reservations
	// fail closed.
	ErrUnavailable = errors.New("budget: budget store unavailable")

	errNotLoaded = errors.New("budget: counters not loaded")
)

func unavailable(err error) error { return fmt.Errorf("%w: %w", ErrUnavailable, err) }

// ReserveReq asks to hold Amount micro-USD for one request.
type ReserveReq struct {
	RequestID      uuid.UUID
	TenantID       string
	IdempotencyKey string // empty means none
	Amount         int64
}

// Reservation is an open hold on a tenant's budget.
type Reservation struct {
	RequestID uuid.UUID
	TenantID  string
	Amount    int64 // currently reserved; Extend keeps it in sync with the ledger row
}

// Manager reserves, extends, settles and releases budget. Postgres (the ledger)
// is the source of truth; Redis holds budget:{tenant} = budget − settled − open
// reservations, rebuilt from the ledger whenever budget:gen is missing.
type Manager struct {
	store         *ledger.Store
	rdb           *redis.Client
	ttl           time.Duration
	reservationOn bool
	log           *slog.Logger

	overReserve atomic.Int64
	lateSettle  atomic.Int64

	// afterLedgerUpdate, when set, runs between a settle/release's ledger
	// update and its Redis adjustment. Test hook.
	afterLedgerUpdate func()
}

// NewManager returns a Manager. ttl is how long a reservation lives before the
// reconciler expires it.
//
// reservationOn = false is the experiment switch (check-then-spend): Reserve
// still writes the ledger row (so idempotency works and spend is recorded) but
// does not decrement Redis, and only rejects when budget:{tenant} is already
// <= 0; Settle then subtracts the settled amount. In that mode Redis tracks
// "budget − settled" and intentionally disagrees with ledger.Store.Remaining,
// which also subtracts open reservations; concurrent requests can overspend.
//
// rdb must be built with Options.MaxRetries = -1 (no automatic retries):
// refunds are INCRBY, which is not idempotent, so a client that re-sends a
// command whose reply was lost could apply a refund twice and push Redis above
// the ledger's truth, letting a tenant overspend. It should also set
// ContextTimeoutEnabled, without which a hung Redis holds each reservation's
// Postgres transaction for the client's ReadTimeout. NewManager logs a
// warning for either.
func NewManager(store *ledger.Store, rdb *redis.Client, ttl time.Duration, reservationOn bool) *Manager {
	if rdb.Options().MaxRetries > 0 { // go-redis normalizes -1 to 0 and unset to 3
		slog.Warn("budget: redis client retries commands (MaxRetries > 0 after normalization); a retried refund can be applied twice and leave the counter above the ledger. Set MaxRetries = -1",
			"max_retries", rdb.Options().MaxRetries)
	}
	if !rdb.Options().ContextTimeoutEnabled {
		slog.Warn("budget: redis client ignores context deadlines (ContextTimeoutEnabled = false); a hung Redis holds each reservation for the full ReadTimeout")
	}
	return &Manager{store: store, rdb: rdb, ttl: ttl, reservationOn: reservationOn, log: slog.Default()}
}

// OverReserveCount is how many settles saw an actual cost above the
// reservation (capped at the reservation). It should stay zero because
// max_tokens is enforced upstream. Settle's actual is meant to be
// provider-reported; callers cap estimates at the reservation themselves.
func (m *Manager) OverReserveCount() int64 { return m.overReserve.Load() }

// LateSettleCount is how many settles and releases found their reservation
// already expired by the reconciler (the request outlived RESERVATION_TTL)
// and corrected it. A steady rate means the TTL is too short.
func (m *Manager) LateSettleCount() int64 { return m.lateSettle.Load() }

func (m *Manager) noteLate(r *Reservation, row ledger.Row, op string) {
	if row.PrevStatus != "expired" {
		return
	}
	m.lateSettle.Add(1)
	m.log.Warn("budget: request outlived its reservation TTL; corrected the expired row",
		"op", op, "request_id", r.RequestID, "tenant", r.TenantID, "reserved", row.Reserved)
}

// Reserve writes a reserved ledger row and takes Amount from budget:{tenant}
// in one Postgres transaction: the row commits only if Redis admitted it.
// Errors: ErrInsufficient, *ledger.ErrDuplicate (the idempotency key is
// taken; nothing was reserved), ErrUnavailable.
func (m *Manager) Reserve(ctx context.Context, req ReserveReq) (*Reservation, error) {
	if req.Amount < 0 {
		return nil, fmt.Errorf("budget: negative amount %d", req.Amount)
	}
	row := ledger.Row{
		RequestID: req.RequestID, TenantID: req.TenantID, IdempotencyKey: req.IdempotencyKey,
		Reserved: req.Amount,
	}
	err := m.withLoadRetry(ctx, req.TenantID, func() error {
		row.ExpiresAt = time.Now().Add(m.ttl)
		return m.admitTx(ctx, req.TenantID, req.Amount, func(ctx context.Context, q ledger.Querier) error {
			err := m.store.On(q).InsertReserved(ctx, row)
			if err != nil && !errors.Is(err, ledger.ErrDuplicateKey) {
				return unavailable(err)
			}
			return err
		})
	})
	if errors.Is(err, ledger.ErrDuplicateKey) {
		// The transaction is rolled back now, so the winner is readable.
		existing, qerr := m.store.ByIdempotencyKey(ctx, req.TenantID, req.IdempotencyKey)
		if qerr != nil {
			return nil, unavailable(qerr)
		}
		return nil, &ledger.ErrDuplicate{Existing: existing}
	}
	if err != nil {
		return nil, err
	}
	return &Reservation{RequestID: req.RequestID, TenantID: req.TenantID, Amount: req.Amount}, nil
}

// Extend grows an open reservation by extra, in the ledger and in Redis, with
// the same all-or-nothing transaction as Reserve. On success r.Amount is the
// new reserved total. Errors: ErrInsufficient, ledger.ErrNotReserved,
// ErrUnavailable.
func (m *Manager) Extend(ctx context.Context, r *Reservation, extra int64) error {
	if extra < 0 {
		return fmt.Errorf("budget: negative extension %d", extra)
	}
	if extra == 0 {
		return nil
	}
	var row ledger.Row
	err := m.withLoadRetry(ctx, r.TenantID, func() error {
		return m.admitTx(ctx, r.TenantID, extra, func(ctx context.Context, q ledger.Querier) error {
			var err error
			row, err = m.store.On(q).AddReserved(ctx, r.RequestID, extra)
			if err != nil && !errors.Is(err, ledger.ErrNotReserved) {
				return unavailable(err)
			}
			return err
		})
	})
	if err != nil {
		return err
	}
	r.Amount = row.Reserved
	return nil
}

// Settle charges min(actual, reserved) and returns the reservation's unused
// part to Redis. A Redis failure after the ledger settled is logged, not
// returned: Redis is then lower than the truth until the next rebuild, which
// errs toward refusing, never overspending.
func (m *Manager) Settle(ctx context.Context, r *Reservation, actual int64, provider string) (int64, error) {
	settled := max(min(actual, r.Amount), 0)
	if actual > r.Amount {
		m.overReserve.Add(1)
		m.log.Warn("budget: actual cost above reservation", "request_id", r.RequestID,
			"tenant", r.TenantID, "actual", actual, "reserved", r.Amount)
	}
	err := m.withSharedLock(ctx, func(conn *pgxpool.Conn) error {
		row, err := m.store.On(conn).Settle(ctx, r.RequestID, settled, provider)
		if err != nil {
			return err
		}
		m.hookAfterLedgerUpdate()
		m.noteLate(r, row, "settle")
		delta := row.Reserved - settled // refund the unused part
		if !m.reservationOn {
			delta = -settled // nothing was held: charge now
		}
		m.adjust(ctx, r, delta)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return settled, nil
}

// Release cancels a reservation without charging and returns all of it.
func (m *Manager) Release(ctx context.Context, r *Reservation) error {
	return m.withSharedLock(ctx, func(conn *pgxpool.Conn) error {
		row, err := m.store.On(conn).Release(ctx, r.RequestID)
		if err != nil {
			return err
		}
		m.hookAfterLedgerUpdate()
		m.noteLate(r, row, "release")
		if m.reservationOn {
			m.adjust(ctx, r, row.Reserved)
		}
		return nil
	})
}

func (m *Manager) hookAfterLedgerUpdate() {
	if m.afterLedgerUpdate != nil {
		m.afterLedgerUpdate()
	}
}

// adjust applies delta to budget:{tenant} if the key exists, logging failures.
func (m *Manager) adjust(ctx context.Context, r *Reservation, delta int64) {
	if delta == 0 {
		return
	}
	if err := refundScript.Run(context.WithoutCancel(ctx), m.rdb, []string{budgetKey(r.TenantID)}, delta).Err(); err != nil {
		m.log.Error("budget: redis adjust failed after ledger update; redis stays low until rebuild",
			"request_id", r.RequestID, "tenant", r.TenantID, "delta", delta, "err", err)
	}
}

// EnsureLoaded rebuilds every budget:{tenant} from the ledger and then sets
// budget:gen, if budget:gen is missing (Redis restarted empty).
func (m *Manager) EnsureLoaded(ctx context.Context) error {
	return m.ensureLoaded(ctx, "")
}

// ensureLoaded holds the exclusive rebuild lock, so no budget change is in
// flight while it reads the ledger. With budget:gen present it only loads
// tenant's key if that is missing (a tenant created after the last rebuild).
func (m *Manager) ensureLoaded(ctx context.Context, tenant string) error {
	conn, err := m.store.Pool().Acquire(ctx)
	if err != nil {
		return unavailable(err)
	}
	if _, err := conn.Exec(ctx, `select pg_advisory_lock($1)`, rebuildLockKey); err != nil {
		destroy(conn)
		return unavailable(err)
	}
	defer unlock(conn, `select pg_advisory_unlock($1)`)

	n, err := m.rdb.Exists(ctx, genKey).Result()
	if err != nil {
		return unavailable(err)
	}
	if n == 1 {
		if tenant == "" {
			return nil
		}
		if n, err := m.rdb.Exists(ctx, budgetKey(tenant)).Result(); err != nil || n == 1 {
			if err != nil {
				return unavailable(err)
			}
			return nil
		}
	}
	rem, err := m.store.On(conn).Remaining(ctx)
	if err != nil {
		return unavailable(err)
	}
	if n == 1 { // generation present, one tenant missing
		v, ok := rem[tenant]
		if !ok {
			return nil // unknown tenant: the caller fails on its retry
		}
		if err := m.rdb.SetNX(ctx, budgetKey(tenant), v, 0).Err(); err != nil {
			return unavailable(err)
		}
		m.log.Info("budget: loaded tenant counter from ledger", "tenant", tenant, "remaining", v)
		return nil
	}
	_, err = m.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		for t, v := range rem {
			p.Set(ctx, budgetKey(t), v, 0)
		}
		p.Set(ctx, genKey, time.Now().UnixNano(), 0) // last: marks the rebuild complete
		return nil
	})
	if err != nil {
		return unavailable(err)
	}
	m.log.Info("budget: rebuilt redis counters from ledger", "tenants", len(rem))
	return nil
}

// withLoadRetry runs op; if the counters were not loaded it rebuilds them and
// runs op once more. A second miss is ErrUnavailable.
func (m *Manager) withLoadRetry(ctx context.Context, tenant string, op func() error) error {
	err := op()
	if !errors.Is(err, errNotLoaded) {
		return err
	}
	if err := m.ensureLoaded(ctx, tenant); err != nil {
		return err
	}
	err = op()
	if errors.Is(err, errNotLoaded) {
		return unavailable(errors.New("budget counters missing after rebuild"))
	}
	return err
}

// admitTx runs, in one transaction holding the shared rebuild lock, write and
// then the admission script for amount (reserve.lua, or check.lua with
// reservation off). It commits only if the script admitted; otherwise it rolls
// back and returns ErrInsufficient, errNotLoaded, ErrUnavailable or write's
// error. A failed commit after Redis was decremented leaves Redis lower than
// the ledger: conservative.
func (m *Manager) admitTx(ctx context.Context, tenant string, amount int64, write func(context.Context, ledger.Querier) error) error {
	tx, err := m.store.Pool().Begin(ctx)
	if err != nil {
		return unavailable(err)
	}
	done := false
	defer func() {
		if !done {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock_shared($1)`, rebuildLockKey); err != nil {
		return unavailable(err)
	}
	if err := write(ctx, tx); err != nil {
		return err
	}
	// From here the client going away must not split the Redis step from the
	// commit, so neither observes ctx cancellation.
	nctx := context.WithoutCancel(ctx)
	script, args := reserveScript, []any{amount}
	if !m.reservationOn {
		script, args = checkScript, nil
	}
	// Bound the script so a hung Redis cannot hold this transaction and its
	// pooled connection. A timeout is handled like any Redis error: roll back,
	// with Redis possibly decremented (low, so conservative).
	sctx, cancel := context.WithTimeout(nctx, redisScriptTimeout)
	res, err := script.Run(sctx, m.rdb, []string{budgetKey(tenant), genKey}, args...).Int64()
	cancel()
	if err != nil {
		return unavailable(err)
	}
	switch res {
	case -1:
		return errNotLoaded
	case 0:
		return ErrInsufficient
	}
	if err := tx.Commit(nctx); err != nil {
		return unavailable(err)
	}
	done = true
	return nil
}

// withSharedLock runs f on a dedicated connection holding the shared rebuild
// lock at session level, so a ledger update that commits on its own and the
// Redis adjustment that follows it are both inside the lock.
func (m *Manager) withSharedLock(ctx context.Context, f func(*pgxpool.Conn) error) error {
	conn, err := m.store.Pool().Acquire(ctx)
	if err != nil {
		return unavailable(err)
	}
	if _, err := conn.Exec(ctx, `select pg_advisory_lock_shared($1)`, rebuildLockKey); err != nil {
		destroy(conn)
		return unavailable(err)
	}
	defer unlock(conn, `select pg_advisory_unlock_shared($1)`)
	err = f(conn)
	if err != nil && !errors.Is(err, ledger.ErrNotReserved) {
		return unavailable(err)
	}
	return err
}

// unlock releases a session advisory lock and returns conn to the pool. If the
// unlock cannot be confirmed the connection is closed instead, which ends the
// session and with it the lock.
func unlock(conn *pgxpool.Conn, sql string) {
	if _, err := conn.Exec(context.Background(), sql, rebuildLockKey); err != nil {
		destroy(conn)
		return
	}
	conn.Release()
}

func destroy(conn *pgxpool.Conn) {
	_ = conn.Hijack().Close(context.Background())
}
