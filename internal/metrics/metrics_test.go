package metrics_test

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/metrics"
	"github.com/tarang802/llm-gateway/internal/router"
)

func TestNilMetricsIsNoOp(t *testing.T) {
	var m *metrics.Metrics
	m.Request("ok")
	m.TTFT(time.Second)
	m.StreamDuration(time.Second)
	m.ActiveStreamStart()
	m.ActiveStreamEnd()
	m.Retry()
	m.RetryDenied()
	m.LimiterDecision("allowed")
	m.Budget("reserved", 5)
	m.SlowClientDisconnect()
	m.InitLimiter("fail_open")
}

func TestCountersAndBudgetKinds(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	m.InitLimiter("fail_closed")
	m.Request("ok")
	m.Request("ok")
	m.Budget("settled", 42)
	m.LimiterDecision("denied")
	m.ActiveStreamStart()
	m.ActiveStreamStart()
	m.ActiveStreamEnd()

	expect := `
# HELP gateway_requests_total Chat requests by outcome.
# TYPE gateway_requests_total counter
gateway_requests_total{outcome="budget_exceeded"} 0
gateway_requests_total{outcome="client_error"} 0
gateway_requests_total{outcome="client_gone"} 0
gateway_requests_total{outcome="duplicate"} 0
gateway_requests_total{outcome="no_healthy"} 0
gateway_requests_total{outcome="ok"} 2
gateway_requests_total{outcome="rate_limited"} 0
gateway_requests_total{outcome="unauthorized"} 0
gateway_requests_total{outcome="unavailable"} 0
gateway_requests_total{outcome="upstream_error"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_requests_total"); err != nil {
		t.Fatal(err)
	}
	expect = `
# HELP gateway_budget_micro_usd_total Micro-USD moved by the budget ledger, by kind.
# TYPE gateway_budget_micro_usd_total counter
gateway_budget_micro_usd_total{kind="expired"} 0
gateway_budget_micro_usd_total{kind="released"} 0
gateway_budget_micro_usd_total{kind="reserved"} 0
gateway_budget_micro_usd_total{kind="settled"} 42
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_budget_micro_usd_total"); err != nil {
		t.Fatal(err)
	}
	expect = `
# HELP gateway_active_streams Streams currently being served.
# TYPE gateway_active_streams gauge
gateway_active_streams 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_active_streams"); err != nil {
		t.Fatal(err)
	}
	expect = `
# HELP gateway_limiter_decisions_total Rate-limiter decisions by configured mode and result.
# TYPE gateway_limiter_decisions_total counter
gateway_limiter_decisions_total{mode="fail_closed",result="allowed"} 0
gateway_limiter_decisions_total{mode="fail_closed",result="degraded_allowed"} 0
gateway_limiter_decisions_total{mode="fail_closed",result="denied"} 1
gateway_limiter_decisions_total{mode="fail_closed",result="unavailable"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_limiter_decisions_total"); err != nil {
		t.Fatal(err)
	}
}

func TestBreakerStateCollector(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	m.ObserveBreakers(func() []router.DeploymentStatus {
		return []router.DeploymentStatus{
			{Name: "a", Breaker: breaker.Snapshot{State: "closed"}},
			{Name: "b", Breaker: breaker.Snapshot{State: "half_open"}},
			{Name: "c", Breaker: breaker.Snapshot{State: "open"}},
		}
	})
	expect := `
# HELP gateway_breaker_state Circuit breaker state per deployment: 0 closed, 1 half_open, 2 open.
# TYPE gateway_breaker_state gauge
gateway_breaker_state{deployment="a"} 0
gateway_breaker_state{deployment="b"} 1
gateway_breaker_state{deployment="c"} 2
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_breaker_state"); err != nil {
		t.Fatal(err)
	}
}

func TestOverReserveCounterFunc(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	n := int64(3)
	m.ObserveOverReserve(func() int64 { return n })
	expect := `
# HELP gateway_budget_settle_over_reserve_total Settles whose provider-reported cost exceeded the reservation.
# TYPE gateway_budget_settle_over_reserve_total counter
gateway_budget_settle_over_reserve_total 3
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_budget_settle_over_reserve_total"); err != nil {
		t.Fatal(err)
	}
}

func TestLateSettleCounterFunc(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	n := int64(2)
	m.ObserveLateSettle(func() int64 { return n })
	expect := `
# HELP gateway_budget_late_settle_total Settles and releases that corrected a reservation the reconciler had already expired.
# TYPE gateway_budget_late_settle_total counter
gateway_budget_late_settle_total 2
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expect), "gateway_budget_late_settle_total"); err != nil {
		t.Fatal(err)
	}
}
