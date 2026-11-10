//go:build integration

// Package testenv provides the integration-test helpers: a fresh Postgres
// schema, a flushed Redis DB and a Toxiproxy client. Each fails the test with
// a message naming the missing environment variable.
package testenv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/ledger"
)

func env(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is not set: start the stack with `docker compose -f deploy/docker-compose.yml up -d` and export REDIS_URL, DATABASE_URL and TOXIPROXY_URL", name)
	}
	return v
}

func randHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// Postgres creates a fresh schema test_<random>, returns a migrated Store whose
// connections use it as search_path (schema_migrations lives inside it too),
// and drops the schema when the test ends.
func Postgres(t *testing.T) *ledger.Store {
	t.Helper()
	dsn := env(t, "DATABASE_URL")
	ctx := context.Background()
	schema := "test_" + randHex(t, 8)

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to DATABASE_URL: %v", err)
	}
	if _, err := admin.Exec(ctx, `create schema `+schema); err != nil {
		admin.Close(ctx)
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), `drop schema `+schema+` cascade`); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		admin.Close(context.Background())
	})

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	store, err := ledger.Open(ctx, u.String())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(store.Close) // runs before the schema drop (LIFO)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return store
}

// Tenant creates a tenant with a random API key and returns both.
func Tenant(t *testing.T, store *ledger.Store, budget int64, rpm int) (ledger.Tenant, string) {
	t.Helper()
	tn := ledger.Tenant{ID: "tenant-" + randHex(t, 4), BudgetMicroUSD: budget, RPMLimit: rpm}
	key := "sk-" + randHex(t, 16)
	if err := store.CreateTenant(context.Background(), tn, key); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	return tn, key
}

// Redis returns a client on the DB named in REDIS_URL, flushed now and again at
// cleanup. Tests using it share that DB, so they must not run in parallel with
// each other (do not call t.Parallel, and keep packages serial with -p 1 if
// more than one package uses it).
func Redis(t *testing.T) *redis.Client {
	t.Helper()
	opt, err := redis.ParseURL(env(t, "REDIS_URL"))
	if err != nil {
		t.Fatalf("parse REDIS_URL: %v", err)
	}
	opt.MaxRetries = -1 // budget refunds are INCRBY: a retried command could apply twice
	opt.ContextTimeoutEnabled = true
	c := redis.NewClient(opt)
	ctx := context.Background()
	if err := c.FlushDB(ctx).Err(); err != nil {
		c.Close()
		t.Fatalf("redis flushdb: %v", err)
	}
	t.Cleanup(func() {
		_ = c.FlushDB(context.Background()).Err()
		c.Close()
	})
	return c
}

// RedisVia returns a client for addr (for example the Toxiproxy listener) with
// the DB and credentials of REDIS_URL, no command retries and context
// deadlines enforced on the socket. It flushes nothing.
func RedisVia(t *testing.T, addr string) *redis.Client {
	t.Helper()
	opt, err := redis.ParseURL(env(t, "REDIS_URL"))
	if err != nil {
		t.Fatalf("parse REDIS_URL: %v", err)
	}
	opt.Addr = addr
	opt.MaxRetries = -1
	opt.ContextTimeoutEnabled = true
	c := redis.NewClient(opt)
	t.Cleanup(func() { c.Close() })
	return c
}

// Toxi is a minimal Toxiproxy HTTP client.
type Toxi struct {
	t    *testing.T
	base string
	http *http.Client

	onDisable map[string]bool // proxies to restore at cleanup
}

// Toxiproxy returns a client for TOXIPROXY_URL. Every proxy it disabled is
// re-enabled at cleanup.
func Toxiproxy(t *testing.T) *Toxi {
	t.Helper()
	x := &Toxi{t: t, base: strings.TrimRight(env(t, "TOXIPROXY_URL"), "/"), http: &http.Client{Timeout: 5 * time.Second}}
	disabled := map[string]bool{}
	x.onDisable = disabled
	t.Cleanup(func() {
		for name := range disabled {
			_ = x.set(name, true)
		}
	})
	return x
}

func (x *Toxi) set(proxy string, enabled bool) error {
	body := fmt.Sprintf(`{"enabled":%t}`, enabled)
	resp, err := x.http.Post(x.base+"/proxies/"+url.PathEscape(proxy), "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("toxiproxy %s: status %d", proxy, resp.StatusCode)
	}
	return nil
}

// Disable cuts the named proxy; Enable restores it.
func (x *Toxi) Disable(proxy string) {
	x.t.Helper()
	if err := x.set(proxy, false); err != nil {
		x.t.Fatalf("disable proxy: %v", err)
	}
	x.onDisable[proxy] = true
}

// Enable restores the named proxy.
func (x *Toxi) Enable(proxy string) {
	x.t.Helper()
	if err := x.set(proxy, true); err != nil {
		x.t.Fatalf("enable proxy: %v", err)
	}
	delete(x.onDisable, proxy)
}

// ToxiproxyRedisAddr returns TOXIPROXY_REDIS_ADDR, the Toxiproxy listener in
// front of Redis.
func ToxiproxyRedisAddr(t *testing.T) string {
	t.Helper()
	return env(t, "TOXIPROXY_REDIS_ADDR")
}

// AddToxic adds a toxic of type typ (for example "timeout" or "latency") to
// the downstream side of proxy, and removes it at cleanup. With type
// "timeout" and {"timeout": 0}, data stops flowing on every connection, new
// and established, until the toxic is removed: a hung Redis.
func (x *Toxi) AddToxic(proxy, name, typ string, attrs map[string]any) {
	x.t.Helper()
	body, err := json.Marshal(map[string]any{"name": name, "type": typ, "stream": "downstream", "attributes": attrs})
	if err != nil {
		x.t.Fatal(err)
	}
	resp, err := x.http.Post(x.base+"/proxies/"+url.PathEscape(proxy)+"/toxics", "application/json", bytes.NewReader(body))
	if err != nil {
		x.t.Fatalf("add toxic: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		x.t.Fatalf("add toxic %s to %s: status %d", name, proxy, resp.StatusCode)
	}
	x.t.Cleanup(func() { x.RemoveToxic(proxy, name) })
}

// RemoveToxic deletes a toxic; a missing toxic is not an error.
func (x *Toxi) RemoveToxic(proxy, name string) {
	req, err := http.NewRequest(http.MethodDelete, x.base+"/proxies/"+url.PathEscape(proxy)+"/toxics/"+url.PathEscape(name), nil)
	if err != nil {
		x.t.Errorf("remove toxic: %v", err)
		return
	}
	resp, err := x.http.Do(req)
	if err != nil {
		x.t.Errorf("remove toxic: %v", err)
		return
	}
	resp.Body.Close()
}
