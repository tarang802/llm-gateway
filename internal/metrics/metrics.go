// Package metrics holds the gateway's Prometheus instruments. Every method on
// *Metrics is safe on a nil receiver and then does nothing, so packages take an
// optional *Metrics and need no guards.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/tarang802/llm-gateway/internal/router"
)

// Request outcomes (label values of gateway_requests_total).
var outcomes = []string{
	"ok", "client_error", "unauthorized", "rate_limited", "budget_exceeded",
	"duplicate", "upstream_error", "no_healthy", "unavailable", "client_gone",
}

// Limiter results (label values of gateway_limiter_decisions_total).
var limiterResults = []string{"allowed", "denied", "degraded_allowed", "unavailable"}

// Budget kinds (label values of gateway_budget_micro_usd_total).
var budgetKinds = []string{"reserved", "settled", "released", "expired"}

// Metrics is the gateway's set of instruments.
type Metrics struct {
	reg prometheus.Registerer

	requests       *prometheus.CounterVec
	ttft           prometheus.Histogram
	streamDuration prometheus.Histogram
	activeStreams  prometheus.Gauge
	retries        prometheus.Counter
	retryDenied    prometheus.Counter
	limiter        *prometheus.CounterVec
	budget         *prometheus.CounterVec
	slowClient     prometheus.Counter

	limiterMode string
}

// New creates the instruments and registers them on reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		reg: reg,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total", Help: "Chat requests by outcome.",
		}, []string{"outcome"}),
		ttft: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "gateway_ttft_seconds",
			Help:    "Time from upstream request to its first response, per successful attempt.",
			Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}),
		streamDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "gateway_stream_duration_seconds",
			Help:    "Time from handler entry to the end of the request.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120},
		}),
		activeStreams: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_active_streams", Help: "Streams currently being served.",
		}),
		retries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_retries_total", Help: "Retries, restarts and continuations the retry budget allowed.",
		}),
		retryDenied: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_retry_budget_denied_total", Help: "Retries refused by the retry budget.",
		}),
		limiter: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_limiter_decisions_total", Help: "Rate-limiter decisions by configured mode and result.",
		}, []string{"mode", "result"}),
		budget: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_budget_micro_usd_total", Help: "Micro-USD moved by the budget ledger, by kind.",
		}, []string{"kind"}),
		slowClient: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_slow_client_disconnects_total", Help: "Clients dropped for not reading fast enough.",
		}),
	}
	reg.MustRegister(m.requests, m.ttft, m.streamDuration, m.activeStreams, m.retries,
		m.retryDenied, m.limiter, m.budget, m.slowClient)
	for _, o := range outcomes {
		m.requests.WithLabelValues(o)
	}
	for _, k := range budgetKinds {
		m.budget.WithLabelValues(k)
	}
	return m
}

// InitLimiter records the configured limiter mode and creates its series so
// they are exported at zero. Call it once at startup, before serving.
func (m *Metrics) InitLimiter(mode string) {
	if m == nil {
		return
	}
	m.limiterMode = mode
	for _, r := range limiterResults {
		m.limiter.WithLabelValues(mode, r)
	}
}

// Request counts one finished request by outcome.
func (m *Metrics) Request(outcome string) {
	if m != nil {
		m.requests.WithLabelValues(outcome).Inc()
	}
}

// TTFT observes one successful upstream attempt's time to first token.
func (m *Metrics) TTFT(d time.Duration) {
	if m != nil {
		m.ttft.Observe(d.Seconds())
	}
}

// StreamDuration observes one request's total handling time.
func (m *Metrics) StreamDuration(d time.Duration) {
	if m != nil {
		m.streamDuration.Observe(d.Seconds())
	}
}

// ActiveStreamStart and ActiveStreamEnd bracket a proxied request.
func (m *Metrics) ActiveStreamStart() {
	if m != nil {
		m.activeStreams.Inc()
	}
}

// ActiveStreamEnd is the counterpart of ActiveStreamStart.
func (m *Metrics) ActiveStreamEnd() {
	if m != nil {
		m.activeStreams.Dec()
	}
}

// Retry counts a retry the budget allowed.
func (m *Metrics) Retry() {
	if m != nil {
		m.retries.Inc()
	}
}

// RetryDenied counts a retry the budget refused.
func (m *Metrics) RetryDenied() {
	if m != nil {
		m.retryDenied.Inc()
	}
}

// LimiterDecision counts one limiter result under the configured mode.
func (m *Metrics) LimiterDecision(result string) {
	if m != nil {
		m.limiter.WithLabelValues(m.limiterMode, result).Inc()
	}
}

// Budget adds micro-USD to gateway_budget_micro_usd_total{kind}.
func (m *Metrics) Budget(kind string, microUSD int64) {
	if m != nil && microUSD > 0 {
		m.budget.WithLabelValues(kind).Add(float64(microUSD))
	}
}

// SlowClientDisconnect counts a request that ended on stream.ErrSlowClient.
func (m *Metrics) SlowClientDisconnect() {
	if m != nil {
		m.slowClient.Inc()
	}
}

// ObserveOverReserve exports gateway_budget_settle_over_reserve_total from the
// budget manager's own counter.
func (m *Metrics) ObserveOverReserve(f func() int64) {
	if m == nil {
		return
	}
	m.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "gateway_budget_settle_over_reserve_total",
		Help: "Settles whose provider-reported cost exceeded the reservation.",
	}, func() float64 { return float64(f()) }))
}

// ObserveLateSettle exports gateway_budget_late_settle_total from the budget
// manager's own counter.
func (m *Metrics) ObserveLateSettle(f func() int64) {
	if m == nil {
		return
	}
	m.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "gateway_budget_late_settle_total",
		Help: "Settles and releases that corrected a reservation the reconciler had already expired.",
	}, func() float64 { return float64(f()) }))
}

var breakerDesc = prometheus.NewDesc("gateway_breaker_state",
	"Circuit breaker state per deployment: 0 closed, 1 half_open, 2 open.", []string{"deployment"}, nil)

type breakerCollector struct {
	snapshot func() []router.DeploymentStatus
}

func (breakerCollector) Describe(ch chan<- *prometheus.Desc) { ch <- breakerDesc }

func (c breakerCollector) Collect(ch chan<- prometheus.Metric) {
	for _, d := range c.snapshot() {
		v := 0.0
		switch d.Breaker.State {
		case "half_open":
			v = 1
		case "open":
			v = 2
		}
		ch <- prometheus.MustNewConstMetric(breakerDesc, prometheus.GaugeValue, v, d.Name)
	}
}

// ObserveBreakers exports gateway_breaker_state, reading snapshot on scrape.
func (m *Metrics) ObserveBreakers(snapshot func() []router.DeploymentStatus) {
	if m != nil {
		m.reg.MustRegister(breakerCollector{snapshot})
	}
}
