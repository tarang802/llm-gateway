// Package xp holds what the experiment programs share: the results header,
// fresh Postgres schemas and Redis clients, an in-process gateway, an SSE
// client that times the first token, and the numbered-token checker.
package xp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/tarang802/llm-gateway/internal/ledger"
	"github.com/tarang802/llm-gateway/internal/sse"
)

// Env returns the environment variable k, or def when it is unset.
func Env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Default endpoints of the local stack (deploy/docker-compose.yml).
const (
	DefaultDatabaseURL = "postgres://gateway:gateway@127.0.0.1:5432/gateway?sslmode=disable"
	DefaultRedisURL    = "redis://127.0.0.1:6379/0"
)

// Die prints err and exits non-zero.
func Die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

// Host describes the machine: OS, CPU model and thread count.
func Host() string {
	cpu, osName := "unknown CPU", runtime.GOOS
	switch runtime.GOOS {
	case "windows":
		if out, err := exec.Command("powershell", "-NoProfile", "-Command",
			"(Get-CimInstance Win32_OperatingSystem).Caption; (Get-CimInstance Win32_Processor).Name").Output(); err == nil {
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if len(lines) >= 2 {
				osName = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(lines[0]), "Microsoft "))
				cpu = strings.TrimSpace(lines[1])
			}
		}
	case "linux":
		if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			if m := regexp.MustCompile(`(?m)^model name\s*:\s*(.+)$`).FindSubmatch(b); m != nil {
				cpu = strings.TrimSpace(string(m[1]))
			}
		}
	}
	return fmt.Sprintf("%s, %s, %d threads", osName, cpu, runtime.NumCPU())
}

// Header is the first line of every results file: date, host, Go version
// and the command that produced it (this program and its arguments).
func Header() string {
	name := strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe")
	cmd := "go run ./experiments/cmd/" + name
	if len(os.Args) > 1 {
		cmd += " " + strings.Join(os.Args[1:], " ")
	}
	return HeaderFor(cmd)
}

// HeaderFor is Header for an arbitrary command.
func HeaderFor(cmd string) string {
	return fmt.Sprintf("_Run %s on %s, %s. Command: `%s`._",
		time.Now().Format("2006-01-02 15:04 MST"), Host(), runtime.Version(), cmd)
}

// Table renders a Markdown table.
func Table(head []string, rows [][]string) string {
	var b strings.Builder
	b.WriteString("| " + strings.Join(head, " | ") + " |\n|")
	for range head {
		b.WriteString("---|")
	}
	b.WriteString("\n")
	for _, r := range rows {
		b.WriteString("| " + strings.Join(r, " | ") + " |\n")
	}
	return b.String()
}

// Pct formats part/total as a percentage with one decimal.
func Pct(part, total int) string {
	if total == 0 {
		return "n/a"
	}
	return strconv.FormatFloat(100*float64(part)/float64(total), 'f', 1, 64)
}

// F formats a float with the given number of decimals.
func F(v float64, decimals int) string { return strconv.FormatFloat(v, 'f', decimals, 64) }

// RandHex returns n random bytes, hex encoded.
func RandHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Schema is a fresh, migrated Postgres schema with its own Store.
type Schema struct {
	Store *ledger.Store
	name  string
	admin *pgx.Conn
}

// NewSchema creates schema xp_<random> on DATABASE_URL and migrates it.
func NewSchema(ctx context.Context) (*Schema, error) {
	dsn := Env("DATABASE_URL", DefaultDatabaseURL)
	name := "xp_" + RandHex(6)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect DATABASE_URL: %w", err)
	}
	if _, err := admin.Exec(ctx, `create schema `+name); err != nil {
		admin.Close(ctx)
		return nil, err
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("search_path", name)
	q.Set("pool_max_conns", "32")
	u.RawQuery = q.Encode()
	store, err := ledger.Open(ctx, u.String())
	if err != nil {
		return nil, err
	}
	if err := store.Migrate(ctx); err != nil {
		store.Close()
		return nil, err
	}
	return &Schema{Store: store, name: name, admin: admin}, nil
}

// Close drops the schema.
func (s *Schema) Close() {
	s.Store.Close()
	_, _ = s.admin.Exec(context.Background(), `drop schema `+s.name+` cascade`)
	s.admin.Close(context.Background())
}

// Tenant creates a tenant with a random id and API key.
func (s *Schema) Tenant(ctx context.Context, budget int64, rpm int) (ledger.Tenant, string, error) {
	t := ledger.Tenant{ID: "xp-" + RandHex(4), BudgetMicroUSD: budget, RPMLimit: rpm}
	key := "sk-" + RandHex(16)
	return t, key, s.Store.CreateTenant(ctx, t, key)
}

// Spend sums a tenant's ledger: settled+expired spend and row counts by status.
func (s *Schema) Spend(ctx context.Context, tenant string) (settled int64, byStatus map[string]int, err error) {
	rows, err := s.Store.Pool().Query(ctx, `select status, count(*), coalesce(sum(settled_micro_usd), 0)::bigint
		from ledger where tenant_id = $1 group by status`, tenant)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	byStatus = map[string]int{}
	for rows.Next() {
		var st string
		var n int
		var sum int64
		if err := rows.Scan(&st, &n, &sum); err != nil {
			return 0, nil, err
		}
		byStatus[st] = n
		settled += sum
	}
	return settled, byStatus, rows.Err()
}

// WaitSettled polls until the tenant has no open reservation (settle runs
// after the client has seen the end of its stream) or the timeout passes.
func (s *Schema) WaitSettled(ctx context.Context, tenant string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var n int
		if err := s.Store.Pool().QueryRow(ctx, `select count(*) from ledger where tenant_id = $1 and status = 'reserved'`, tenant).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d reservations still open after %v", n, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Redis returns a client for REDIS_URL with command retries off (budget
// refunds are INCRBY; a retried one could apply twice). addr, when non-empty,
// replaces the host:port (for the Toxiproxy listener).
func Redis(addr string) (*redis.Client, error) {
	opt, err := redis.ParseURL(Env("REDIS_URL", DefaultRedisURL))
	if err != nil {
		return nil, err
	}
	if addr != "" {
		opt.Addr = addr
	}
	opt.MaxRetries = -1
	opt.ContextTimeoutEnabled = true
	opt.PoolSize = 256
	return redis.NewClient(opt), nil
}

// Result is what one streaming request looked like from the client.
type Result struct {
	Status   int
	Text     string        // concatenated delta content
	Done     bool          // saw data: [DONE]
	ErrFrame bool          // saw event: error
	TTFT     time.Duration // send to first content byte; 0 when none arrived
	Total    time.Duration // send to end of stream
	Err      error         // transport error
}

// OK is a stream that ended with [DONE] and no error frame.
func (r Result) OK() bool { return r.Status == 200 && r.Done && !r.ErrFrame && r.Err == nil }

// Client is an HTTP client sized for many concurrent streams. It retries a
// refused TCP connect for up to 15 seconds: Windows client editions cap a
// listener's accept backlog at 200, so a burst of several hundred
// simultaneous connects is partly refused before the server sees it. The
// request itself is never retried.
func Client() *http.Client {
	d := &net.Dialer{Timeout: 5 * time.Second}
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		deadline := time.Now().Add(15 * time.Second)
		for {
			c, err := d.DialContext(ctx, network, addr)
			if err == nil || !refused(err) || time.Now().After(deadline) || ctx.Err() != nil {
				return c, err
			}
			time.Sleep(time.Duration(5+mrand.IntN(20)) * time.Millisecond)
		}
	}
	return &http.Client{Transport: &http.Transport{
		DialContext:         dial,
		MaxIdleConns:        10000,
		MaxIdleConnsPerHost: 10000,
		IdleConnTimeout:     90 * time.Second,
	}}
}

// refused reports a refused TCP connect (WSAECONNREFUSED is 10061).
func refused(err error) bool {
	var errno syscall.Errno
	return errors.As(err, &errno) && (errno == syscall.ECONNREFUSED || errno == 10061)
}

// Stream posts body to url (a chat completions endpoint) and reads the SSE
// response to the end.
func Stream(ctx context.Context, hc *http.Client, url, key, body string) Result {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return Result{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	start := time.Now()
	resp, err := hc.Do(req)
	if err != nil {
		return Result{Err: err, Total: time.Since(start)}
	}
	defer resp.Body.Close()
	res := Result{Status: resp.StatusCode}
	if resp.StatusCode != 200 {
		_, _ = io.Copy(io.Discard, resp.Body)
		res.Total = time.Since(start)
		return res
	}
	var text strings.Builder
	rd := sse.NewReader(resp.Body, 1<<20)
	for {
		ev, err := rd.Next()
		if err != nil {
			if err != io.EOF {
				res.Err = err
			}
			break
		}
		if ev.Name == "error" {
			res.ErrFrame = true
			continue
		}
		if bytes.Equal(ev.Data, []byte("[DONE]")) {
			res.Done = true
			break
		}
		if c := Content(ev.Data); c != "" {
			if res.TTFT == 0 {
				res.TTFT = time.Since(start)
			}
			text.WriteString(c)
		}
	}
	res.Total = time.Since(start)
	res.Text = text.String()
	return res
}

// Content extracts choices[0].delta.content from a chunk.
func Content(data []byte) string {
	var c struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &c) != nil || len(c.Choices) == 0 {
		return ""
	}
	return c.Choices[0].Delta.Content
}

// Body is a chat request body for model with maxTokens.
func Body(model string, maxTokens int) string {
	return fmt.Sprintf(`{"model":%q,"stream":true,"max_tokens":%d,"messages":[{"role":"user","content":"Count for me."}]}`, model, maxTokens)
}

var tokRe = regexp.MustCompile(`^tok(\d{4})$`)

// Seq checks client text against the fake provider's numbered tokens.
//   - Garbled: the text is not exactly "tok0001 tok0002 … tokNNNN " for some
//     N: a gap, a reordering, a repeat or a fragment.
//   - Duplicated: some token number appears more than once.
//   - Count: tokens parsed.
func Seq(text string) (garbled, duplicated bool, count int) {
	fields := strings.Fields(text)
	seen := map[int]bool{}
	for i, f := range fields {
		m := tokRe.FindStringSubmatch(f)
		if m == nil {
			garbled = true
			continue
		}
		n, _ := strconv.Atoi(m[1])
		if seen[n] {
			duplicated = true
		}
		seen[n] = true
		if n != i+1 {
			garbled = true
		}
	}
	if text != "" && !strings.HasSuffix(text, " ") {
		garbled = true // a token cut mid-way
	}
	return garbled, duplicated, len(fields)
}

// Percentile returns the p-th percentile (0..100) of ds by nearest rank.
func Percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(float64(len(s))*p/100+0.5) - 1
	i = max(0, min(i, len(s)-1))
	return s[i]
}

// Mean of ds.
func Mean(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	var sum time.Duration
	for _, d := range ds {
		sum += d
	}
	return sum / time.Duration(len(ds))
}

// Ms formats a duration in milliseconds with the given decimals.
func Ms(d time.Duration, decimals int) string {
	return F(float64(d)/float64(time.Millisecond), decimals)
}
