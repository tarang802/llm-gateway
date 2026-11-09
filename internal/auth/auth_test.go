package auth_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/auth"
	"github.com/tarang802/llm-gateway/internal/ledger"
)

type stubStore struct {
	calls atomic.Int64
	keys  map[string]ledger.Tenant // keyed by string(hash)
	err   error
}

func newStub(key string, t ledger.Tenant) *stubStore {
	h := sha256.Sum256([]byte(key))
	return &stubStore{keys: map[string]ledger.Tenant{string(h[:]): t}}
}

func (s *stubStore) TenantByKeyHash(_ context.Context, hash []byte) (ledger.Tenant, error) {
	s.calls.Add(1)
	if s.err != nil {
		return ledger.Tenant{}, s.err
	}
	if t, ok := s.keys[string(hash)]; ok {
		return t, nil
	}
	return ledger.Tenant{}, ledger.ErrNotFound
}

func TestAuthHashLookup(t *testing.T) {
	want := ledger.Tenant{ID: "acme", BudgetMicroUSD: 5, RPMLimit: 10}
	a := auth.New(newStub("sk-secret", want), time.Second, time.Now)
	got, err := a.Tenant(context.Background(), "Bearer sk-secret")
	if err != nil || got != want {
		t.Fatalf("got %+v, %v", got, err)
	}
	sum := sha256.Sum256([]byte("sk-secret"))
	if !bytes.Equal(ledger.HashKey("sk-secret"), sum[:]) {
		t.Fatal("HashKey is not sha256")
	}
}

func TestMalformedHeaders(t *testing.T) {
	a := auth.New(newStub("k", ledger.Tenant{ID: "t"}), time.Second, time.Now)
	for _, h := range []string{"", "Bearer", "Bearer ", "k", "Basic k", "bearer k", "Bearer wrong"} {
		if _, err := a.Tenant(context.Background(), h); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("header %q: err %v, want ErrUnauthorized", h, err)
		}
	}
}

func TestStoreErrorPassesThrough(t *testing.T) {
	st := newStub("k", ledger.Tenant{ID: "t"})
	boom := errors.New("db down")
	st.err = boom
	a := auth.New(st, time.Second, time.Now)
	_, err := a.Tenant(context.Background(), "Bearer k")
	if !errors.Is(err, boom) || errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("err = %v, want the store error", err)
	}
}

func TestCacheTTLAndNegative(t *testing.T) {
	st := newStub("k", ledger.Tenant{ID: "t"})
	now := time.Unix(1000, 0)
	var mu sync.Mutex
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	a := auth.New(st, 30*time.Second, clock)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if _, err := a.Tenant(ctx, "Bearer k"); err != nil {
			t.Fatal(err)
		}
	}
	if n := st.calls.Load(); n != 1 {
		t.Fatalf("%d lookups, want 1 (cached)", n)
	}
	mu.Lock()
	now = now.Add(31 * time.Second)
	mu.Unlock()
	if _, err := a.Tenant(ctx, "Bearer k"); err != nil {
		t.Fatal(err)
	}
	if n := st.calls.Load(); n != 2 {
		t.Fatalf("%d lookups, want 2 after TTL", n)
	}

	// Failures are never cached.
	before := st.calls.Load()
	for i := 0; i < 3; i++ {
		_, _ = a.Tenant(ctx, "Bearer nope")
	}
	if n := st.calls.Load() - before; n != 3 {
		t.Fatalf("%d lookups for a bad key, want 3 (negative results uncached)", n)
	}
}

func TestConcurrentUse(t *testing.T) {
	a := auth.New(newStub("k", ledger.Tenant{ID: "t"}), time.Second, time.Now)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if _, err := a.Tenant(context.Background(), "Bearer k"); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
