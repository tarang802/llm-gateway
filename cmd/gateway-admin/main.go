// Command gateway-admin manages tenants in the gateway's Postgres ledger.
//
//	gateway-admin create-tenant -id acme -budget 5000000 -rpm 600
//
// creates tenant acme with a 5,000,000 µ$ ($5) budget and a 600 rpm limit,
// and prints its new API key. The key is shown once; only its sha256 is
// stored. DATABASE_URL names the database; migrations are applied first.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"os"

	"github.com/tarang802/llm-gateway/internal/ledger"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: gateway-admin create-tenant -id ID -budget MICRO_USD -rpm N")
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "create-tenant" {
		usage()
	}
	fs := flag.NewFlagSet("create-tenant", flag.ExitOnError)
	id := fs.String("id", "", "tenant id")
	budget := fs.Int64("budget", 0, "budget in micro-USD")
	rpm := fs.Int("rpm", 60, "rate limit, requests per minute")
	_ = fs.Parse(os.Args[2:])
	if *id == "" || *budget < 0 || *rpm <= 0 {
		usage()
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(1)
	}
	ctx := context.Background()
	store, err := ledger.Open(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open ledger:", err)
		os.Exit(1)
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	key := "sk-" + hex.EncodeToString(b)
	if err := store.CreateTenant(ctx, ledger.Tenant{ID: *id, BudgetMicroUSD: *budget, RPMLimit: *rpm}, key); err != nil {
		fmt.Fprintln(os.Stderr, "create tenant:", err)
		os.Exit(1)
	}
	fmt.Println(key)
}
