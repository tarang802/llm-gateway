// Command gateway-admin manages tenants in the gateway's Postgres ledger.
//
//	gateway-admin create-tenant -id acme -budget 5000000 -rpm 600
//	gateway-admin set-budget    -id acme -budget 9000000
//	gateway-admin rotate-key    -id acme
//
// create-tenant creates tenant acme with a 5,000,000 µ$ ($5) budget and a 600
// rpm limit and prints its new API key. set-budget replaces the budget; it
// also needs REDIS_URL, because it drops the tenant's cached counter so
// running gateways apply the change on the next request. rotate-key replaces
// the tenant's API key and prints the new one; gateways cache keys for up to
// 30 seconds, so the old key keeps working that long.
//
// A key is shown once; only its sha256 is stored. DATABASE_URL names the
// database; migrations are applied first.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/budget"
	"github.com/tarang802/llm-gateway/internal/ledger"
)

const usageText = `usage:
  gateway-admin create-tenant -id ID -budget MICRO_USD [-rpm N]
  gateway-admin set-budget    -id ID -budget MICRO_USD
  gateway-admin rotate-key    -id ID`

// errUsage marks a command line that does not parse.
var errUsage = errors.New("bad arguments")

// app runs commands against a ledger. redis is opened only by the commands
// that need it.
type app struct {
	store *ledger.Store
	redis func() (*redis.Client, error)
	out   io.Writer
}

// command is a parsed command line.
type command struct {
	name   string
	id     string
	budget int64
	rpm    int
}

// parse returns errUsage for a command line that names no command, lacks a
// required flag or carries an out-of-range value.
func parse(args []string) (command, error) {
	if len(args) == 0 {
		return command{}, errUsage
	}
	c := command{name: args[0]}
	fs := flag.NewFlagSet(c.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&c.id, "id", "", "tenant id")
	fs.Int64Var(&c.budget, "budget", -1, "budget in micro-USD")
	fs.IntVar(&c.rpm, "rpm", 60, "rate limit, requests per minute")
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 0 || c.id == "" {
		return command{}, errUsage
	}
	switch c.name {
	case "create-tenant":
		if c.budget < 0 || c.rpm <= 0 {
			return command{}, errUsage
		}
	case "set-budget":
		if c.budget < 0 {
			return command{}, errUsage
		}
	case "rotate-key":
	default:
		return command{}, errUsage
	}
	return c, nil
}

func (a app) run(ctx context.Context, args []string) error {
	c, err := parse(args)
	if err != nil {
		return err
	}
	switch c.name {
	case "create-tenant":
		key, err := newKey()
		if err != nil {
			return err
		}
		t := ledger.Tenant{ID: c.id, BudgetMicroUSD: c.budget, RPMLimit: c.rpm}
		if err := a.store.CreateTenant(ctx, t, key); err != nil {
			return fmt.Errorf("create tenant: %w", err)
		}
		fmt.Fprintln(a.out, key)
	case "set-budget":
		rdb, err := a.redis()
		if err != nil {
			return err
		}
		if err := budget.SetBudget(ctx, a.store, rdb, c.id, c.budget); err != nil {
			return fmt.Errorf("set budget: %w", err)
		}
	case "rotate-key":
		key, err := newKey()
		if err != nil {
			return err
		}
		if err := a.store.RotateKey(ctx, c.id, key); err != nil {
			return fmt.Errorf("rotate key: %w", err)
		}
		fmt.Fprintln(a.out, key)
	}
	return nil
}

func newKey() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "sk-" + hex.EncodeToString(b), nil
}

func main() {
	if err := realMain(); err != nil {
		if errors.Is(err, errUsage) {
			fmt.Fprintln(os.Stderr, usageText)
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func realMain() error {
	// Reject a bad command line before touching the database.
	if _, err := parse(os.Args[1:]); err != nil {
		return err
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	ctx := context.Background()
	store, err := ledger.Open(ctx, dsn)
	if err != nil {
		return fmt.Errorf("open ledger: %w", err)
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	var rdb *redis.Client
	defer func() {
		if rdb != nil {
			rdb.Close()
		}
	}()
	a := app{store: store, out: os.Stdout, redis: func() (*redis.Client, error) {
		u := os.Getenv("REDIS_URL")
		if u == "" {
			return nil, errors.New("REDIS_URL is required for set-budget")
		}
		opt, err := redis.ParseURL(u)
		if err != nil {
			return nil, fmt.Errorf("REDIS_URL: %w", err)
		}
		opt.MaxRetries = -1
		opt.ContextTimeoutEnabled = true
		rdb = redis.NewClient(opt)
		return rdb, nil
	}}
	return a.run(ctx, os.Args[1:])
}
