// Package auth resolves an Authorization header to a tenant.
package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/internal/ledger"
)

// ErrUnauthorized means the header is missing, malformed or names no tenant.
var ErrUnauthorized = errors.New("auth: invalid api key")

type tenantLookup interface {
	TenantByKeyHash(ctx context.Context, hash []byte) (ledger.Tenant, error)
}

type entry struct {
	tenant  ledger.Tenant
	expires time.Time
}

// Authenticator caches successful lookups for a short TTL so the hot path does
// not hit Postgres per request. Failures are never cached. Safe for
// concurrent use.
type Authenticator struct {
	store tenantLookup
	ttl   time.Duration
	now   func() time.Time

	mu    sync.Mutex
	cache map[string]entry // keyed by string(sha256(key))
}

// New returns an Authenticator. now may be nil (time.Now).
func New(store tenantLookup, ttl time.Duration, now func() time.Time) *Authenticator {
	if now == nil {
		now = time.Now
	}
	return &Authenticator{store: store, ttl: ttl, now: now, cache: map[string]entry{}}
}

const pruneAbove = 1024

// Tenant authenticates an "Authorization: Bearer <key>" header value.
func (a *Authenticator) Tenant(ctx context.Context, header string) (ledger.Tenant, error) {
	key, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || key == "" {
		return ledger.Tenant{}, ErrUnauthorized
	}
	hash := ledger.HashKey(key)
	ck := string(hash)

	now := a.now()
	a.mu.Lock()
	e, hit := a.cache[ck]
	if hit && !now.Before(e.expires) {
		delete(a.cache, ck)
		hit = false
	}
	a.mu.Unlock()
	if hit {
		return e.tenant, nil
	}

	t, err := a.store.TenantByKeyHash(ctx, hash)
	if errors.Is(err, ledger.ErrNotFound) {
		return ledger.Tenant{}, ErrUnauthorized
	}
	if err != nil {
		return ledger.Tenant{}, err
	}

	a.mu.Lock()
	if len(a.cache) >= pruneAbove {
		for k, v := range a.cache {
			if !now.Before(v.expires) {
				delete(a.cache, k)
			}
		}
	}
	a.cache[ck] = entry{tenant: t, expires: now.Add(a.ttl)}
	a.mu.Unlock()
	return t, nil
}
