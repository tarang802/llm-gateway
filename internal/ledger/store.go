// Package ledger is the Postgres source of truth for tenants and money.
// All amounts are int64 micro-USD.
package ledger

import (
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

var (
	// ErrNotFound means no tenant matches the lookup.
	ErrNotFound = errors.New("ledger: not found")
	// ErrNotReserved means the row is missing or already settled or released
	// (Settle and Release also accept an expired row; AddReserved does not).
	ErrNotReserved = errors.New("ledger: request is not in the reserved state")
	// ErrDuplicateKey is what InsertReserved returns on a view (see On) when
	// the (tenant, idempotency key) is taken. The surrounding transaction is
	// aborted, so the existing row cannot be read through it: roll back, then
	// call ByIdempotencyKey on the Store.
	ErrDuplicateKey = errors.New("ledger: duplicate idempotency key")
)

// ErrDuplicate reports an insert that collided on (tenant_id, idempotency_key).
type ErrDuplicate struct{ Existing Row }

func (e *ErrDuplicate) Error() string {
	return "ledger: duplicate idempotency key (request " + e.Existing.RequestID.String() + ")"
}

const (
	pgUniqueViolation = "23505"
	idempotencyUnique = "ledger_idempotency"
)

// Tenant is an API customer.
type Tenant struct {
	ID             string
	BudgetMicroUSD int64
	RPMLimit       int
}

// Row is one ledger entry.
type Row struct {
	RequestID      uuid.UUID
	TenantID       string
	IdempotencyKey string // empty when the request had none
	Provider       string
	Status         string
	Reserved       int64
	Settled        *int64
	CreatedAt      time.Time
	ExpiresAt      time.Time
	// PrevStatus is the status a Settle or Release moved the row from:
	// "reserved", or "expired" for a late settle. Empty elsewhere.
	PrevStatus string
}

// HashKey is the one place an API key becomes its stored form: sha256.
func HashKey(apiKey string) []byte {
	h := sha256.Sum256([]byte(apiKey))
	return h[:]
}

// Querier runs statements. *pgxpool.Pool, *pgxpool.Conn and pgx.Tx satisfy it.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Store is a Postgres-backed ledger.
type Store struct {
	pool *pgxpool.Pool
	q    Querier // where statements run: the pool, or a caller's tx/conn
	view bool    // q is not the pool
}

// On returns a view of the store whose statements run on q, typically a
// transaction or a dedicated connection the caller controls (and commits or
// releases). Only the ledger statements use q; Migrate, Close and Pool still
// refer to the underlying pool.
func (s *Store) On(q Querier) *Store {
	return &Store{pool: s.pool, q: q, view: true}
}

// Open connects to Postgres.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool, q: pool}, nil
}

// Close releases the connection pool.
func (s *Store) Close() { s.pool.Close() }

// Pool exposes the pool to sibling packages that run their own queries
// (health checks, the budget manager).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Migrate applies embedded migrations that have not run yet. It is idempotent
// and safe to call from several processes at once.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		return err
	}
	type mig struct {
		version int
		sql     string
	}
	var migs []mig
	for _, e := range entries {
		prefix, _, _ := strings.Cut(e.Name(), "_")
		v, err := strconv.Atoi(prefix)
		if err != nil {
			return fmt.Errorf("migration %q: name must start with a version number", e.Name())
		}
		b, err := migrationFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return err
		}
		migs = append(migs, mig{v, string(b)})
	}
	sort.Slice(migs, func(i, j int) bool { return migs[i].version < migs[j].version })

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(7243001)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `create table if not exists schema_migrations (version int primary key)`); err != nil {
		return err
	}
	for _, m := range migs {
		var done bool
		if err := tx.QueryRow(ctx, `select exists (select 1 from schema_migrations where version = $1)`, m.version).Scan(&done); err != nil {
			return err
		}
		if done {
			continue
		}
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return fmt.Errorf("migration %d: %w", m.version, err)
		}
		if _, err := tx.Exec(ctx, `insert into schema_migrations (version) values ($1)`, m.version); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// AppliedMigrations returns how many migrations are recorded.
func (s *Store) AppliedMigrations(ctx context.Context) (int, error) {
	var n int
	err := s.q.QueryRow(ctx, `select count(*) from schema_migrations`).Scan(&n)
	return n, err
}

// CreateTenant stores a tenant and the sha256 of its API key.
func (s *Store) CreateTenant(ctx context.Context, t Tenant, apiKey string) error {
	_, err := s.q.Exec(ctx,
		`insert into tenants (id, api_key_hash, budget_micro_usd, rpm_limit) values ($1, $2, $3, $4)`,
		t.ID, HashKey(apiKey), t.BudgetMicroUSD, t.RPMLimit)
	return err
}

// SetBudget replaces a tenant's budget. ErrNotFound if there is no such
// tenant. Callers that run beside a gateway use budget.SetBudget, which also
// refreshes the gateway's cached counter.
func (s *Store) SetBudget(ctx context.Context, id string, budgetMicroUSD int64) error {
	tag, err := s.q.Exec(ctx, `update tenants set budget_micro_usd = $2 where id = $1`, id, budgetMicroUSD)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateKey replaces a tenant's API key with apiKey, storing its sha256.
// ErrNotFound if there is no such tenant.
func (s *Store) RotateKey(ctx context.Context, id, apiKey string) error {
	tag, err := s.q.Exec(ctx, `update tenants set api_key_hash = $2 where id = $1`, id, HashKey(apiKey))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// TenantByKeyHash looks a tenant up by the sha256 of its API key.
func (s *Store) TenantByKeyHash(ctx context.Context, hash []byte) (Tenant, error) {
	var t Tenant
	err := s.q.QueryRow(ctx,
		`select id, budget_micro_usd, rpm_limit from tenants where api_key_hash = $1`, hash,
	).Scan(&t.ID, &t.BudgetMicroUSD, &t.RPMLimit)
	if errors.Is(err, pgx.ErrNoRows) {
		return Tenant{}, ErrNotFound
	}
	return t, err
}

const rowCols = `request_id, tenant_id, coalesce(idempotency_key, ''), coalesce(provider, ''),
	status, reserved_micro_usd, settled_micro_usd, created_at, expires_at`

func scanRow(r pgx.Row) (Row, error) {
	var x Row
	err := r.Scan(&x.RequestID, &x.TenantID, &x.IdempotencyKey, &x.Provider,
		&x.Status, &x.Reserved, &x.Settled, &x.CreatedAt, &x.ExpiresAt)
	return x, err
}

// InsertReserved records a new reservation. A reused (tenant, idempotency key)
// returns *ErrDuplicate carrying the row that already holds it; on a view (see
// On) it returns ErrDuplicateKey instead. An empty IdempotencyKey is stored as
// NULL and never collides.
func (s *Store) InsertReserved(ctx context.Context, r Row) error {
	var key *string
	if r.IdempotencyKey != "" {
		key = &r.IdempotencyKey
	}
	created := r.CreatedAt
	if created.IsZero() {
		created = time.Now()
	}
	_, err := s.q.Exec(ctx,
		`insert into ledger (request_id, tenant_id, idempotency_key, reserved_micro_usd, status, created_at, expires_at)
		 values ($1, $2, $3, $4, 'reserved', $5, $6)`,
		r.RequestID, r.TenantID, key, r.Reserved, created, r.ExpiresAt)
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == pgUniqueViolation && pe.ConstraintName == idempotencyUnique && key != nil {
		if s.view {
			return ErrDuplicateKey
		}
		existing, qerr := s.ByIdempotencyKey(ctx, r.TenantID, *key)
		if qerr != nil {
			return qerr
		}
		return &ErrDuplicate{Existing: existing}
	}
	return err
}

// ByIdempotencyKey returns the row holding (tenant, key), or ErrNotFound.
func (s *Store) ByIdempotencyKey(ctx context.Context, tenant, key string) (Row, error) {
	row, err := scanRow(s.q.QueryRow(ctx,
		`select `+rowCols+` from ledger where tenant_id = $1 and idempotency_key = $2`, tenant, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return Row{}, ErrNotFound
	}
	return row, err
}

// AddReserved grows an open reservation by extra and returns the updated row;
// ErrNotReserved if it is no longer reserved.
func (s *Store) AddReserved(ctx context.Context, id uuid.UUID, extra int64) (Row, error) {
	row, err := scanRow(s.q.QueryRow(ctx,
		`update ledger set reserved_micro_usd = reserved_micro_usd + $2
		 where request_id = $1 and status = 'reserved' returning `+rowCols, id, extra))
	if errors.Is(err, pgx.ErrNoRows) {
		return Row{}, ErrNotReserved
	}
	return row, err
}

// transition ends a reservation that is reserved, or that the reconciler
// already expired (a request that outlived its TTL). An expired row counts
// its full reservation in Remaining, just as a reserved one does, so moving
// it on keeps Redis and the ledger equal as long as the caller applies the
// same refund it would for a reserved row.
func (s *Store) transition(ctx context.Context, id uuid.UUID, set string, args ...any) (Row, error) {
	var x Row
	err := s.q.QueryRow(ctx,
		`update ledger set `+set+`, settled_at = now()
		 from (select request_id as rid, status as prev from ledger where request_id = $1 for update) p
		 where request_id = p.rid and p.prev in ('reserved', 'expired')
		 returning `+rowCols+`, p.prev`,
		append([]any{id}, args...)...).Scan(&x.RequestID, &x.TenantID, &x.IdempotencyKey, &x.Provider,
		&x.Status, &x.Reserved, &x.Settled, &x.CreatedAt, &x.ExpiresAt, &x.PrevStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return Row{}, ErrNotReserved
	}
	return x, err
}

// Settle records the final cost of a reserved (or expired) request.
func (s *Store) Settle(ctx context.Context, id uuid.UUID, settled int64, provider string) (Row, error) {
	return s.transition(ctx, id, `status = 'settled', settled_micro_usd = $2, provider = $3`, settled, provider)
}

// Release gives a reserved (or expired) reservation back without charging.
func (s *Store) Release(ctx context.Context, id uuid.UUID) (Row, error) {
	return s.transition(ctx, id, `status = 'released'`)
}

// ExpireStale charges the full reservation of every reserved row past its
// expiry and returns the rows it changed.
func (s *Store) ExpireStale(ctx context.Context, now time.Time) ([]Row, error) {
	rows, err := s.q.Query(ctx,
		`update ledger set status = 'expired', settled_micro_usd = reserved_micro_usd, settled_at = now()
		 where status = 'reserved' and expires_at < $1 returning `+rowCols, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Remaining returns, for every tenant, budget minus settled/expired spend minus
// open reservations. Tenants with no ledger rows have their full budget.
func (s *Store) Remaining(ctx context.Context) (map[string]int64, error) {
	rows, err := s.q.Query(ctx, `
		select t.id, t.budget_micro_usd - coalesce(sum(case
				when l.status in ('settled', 'expired') then l.settled_micro_usd
				when l.status = 'reserved' then l.reserved_micro_usd
				else 0 end), 0)::bigint
		from tenants t left join ledger l on l.tenant_id = t.id
		group by t.id, t.budget_micro_usd`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var id string
		var rem int64
		if err := rows.Scan(&id, &rem); err != nil {
			return nil, err
		}
		out[id] = rem
	}
	return out, rows.Err()
}
