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
	// ErrNotReserved means the row is missing or no longer in the reserved state.
	ErrNotReserved = errors.New("ledger: request is not in the reserved state")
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
}

// HashKey is the one place an API key becomes its stored form: sha256.
func HashKey(apiKey string) []byte {
	h := sha256.Sum256([]byte(apiKey))
	return h[:]
}

// Store is a Postgres-backed ledger.
type Store struct {
	pool *pgxpool.Pool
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
	return &Store{pool: pool}, nil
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
	err := s.pool.QueryRow(ctx, `select count(*) from schema_migrations`).Scan(&n)
	return n, err
}

// CreateTenant stores a tenant and the sha256 of its API key.
func (s *Store) CreateTenant(ctx context.Context, t Tenant, apiKey string) error {
	_, err := s.pool.Exec(ctx,
		`insert into tenants (id, api_key_hash, budget_micro_usd, rpm_limit) values ($1, $2, $3, $4)`,
		t.ID, HashKey(apiKey), t.BudgetMicroUSD, t.RPMLimit)
	return err
}

// TenantByKeyHash looks a tenant up by the sha256 of its API key.
func (s *Store) TenantByKeyHash(ctx context.Context, hash []byte) (Tenant, error) {
	var t Tenant
	err := s.pool.QueryRow(ctx,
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
// returns *ErrDuplicate carrying the row that already holds it. An empty
// IdempotencyKey is stored as NULL and never collides.
func (s *Store) InsertReserved(ctx context.Context, r Row) error {
	var key *string
	if r.IdempotencyKey != "" {
		key = &r.IdempotencyKey
	}
	created := r.CreatedAt
	if created.IsZero() {
		created = time.Now()
	}
	_, err := s.pool.Exec(ctx,
		`insert into ledger (request_id, tenant_id, idempotency_key, reserved_micro_usd, status, created_at, expires_at)
		 values ($1, $2, $3, $4, 'reserved', $5, $6)`,
		r.RequestID, r.TenantID, key, r.Reserved, created, r.ExpiresAt)
	var pe *pgconn.PgError
	if errors.As(err, &pe) && pe.Code == pgUniqueViolation && pe.ConstraintName == idempotencyUnique && key != nil {
		existing, qerr := scanRow(s.pool.QueryRow(ctx,
			`select `+rowCols+` from ledger where tenant_id = $1 and idempotency_key = $2`, r.TenantID, *key))
		if qerr != nil {
			return qerr
		}
		return &ErrDuplicate{Existing: existing}
	}
	return err
}

func (s *Store) transition(ctx context.Context, id uuid.UUID, set string, args ...any) (Row, error) {
	row, err := scanRow(s.pool.QueryRow(ctx,
		`update ledger set `+set+`, settled_at = now() where request_id = $1 and status = 'reserved' returning `+rowCols,
		append([]any{id}, args...)...))
	if errors.Is(err, pgx.ErrNoRows) {
		return Row{}, ErrNotReserved
	}
	return row, err
}

// Settle records the final cost of a reserved request.
func (s *Store) Settle(ctx context.Context, id uuid.UUID, settled int64, provider string) (Row, error) {
	return s.transition(ctx, id, `status = 'settled', settled_micro_usd = $2, provider = $3`, settled, provider)
}

// Release gives a reservation back without charging.
func (s *Store) Release(ctx context.Context, id uuid.UUID) (Row, error) {
	return s.transition(ctx, id, `status = 'released'`)
}

// ExpireStale charges the full reservation of every reserved row past its
// expiry and returns the rows it changed.
func (s *Store) ExpireStale(ctx context.Context, now time.Time) ([]Row, error) {
	rows, err := s.pool.Query(ctx,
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
	rows, err := s.pool.Query(ctx, `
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
