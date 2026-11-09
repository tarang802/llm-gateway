// Package router picks a healthy deployment for a model, by weight or by
// lowest observed time to first token.
package router

import (
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/internal/breaker"
	"github.com/tarang802/llm-gateway/internal/config"
)

// Errors returned by Pick.
var (
	// ErrUnknownModel means no configured deployment serves the model.
	ErrUnknownModel = errors.New("router: unknown model")
	// ErrNoHealthy means every deployment for the model is excluded or its
	// breaker refused admission.
	ErrNoHealthy = errors.New("router: no healthy deployment")
)

// Policy selects how Pick chooses among admitted candidates.
type Policy int

const (
	// Weighted picks at random in proportion to deployment weight.
	Weighted Policy = iota
	// EWMA picks the deployment with the lowest smoothed TTFT.
	EWMA
)

const ewmaAlpha = 0.2

// DeploymentStatus is the admin view of one deployment.
type DeploymentStatus struct {
	Name       string           `json:"name"`
	Model      string           `json:"model"`
	Weight     int              `json:"weight"`
	Breaker    breaker.Snapshot `json:"breaker"`
	EWMATTFTms float64          `json:"ewma_ttft_ms"`
}

type entry struct {
	dep config.Deployment
	br  *breaker.Breaker
}

// Router is safe for concurrent use.
type Router struct {
	policy  Policy
	entries []*entry // configuration order
	byName  map[string]*entry

	rndMu sync.Mutex // rand.Rand is not goroutine-safe
	rnd   *rand.Rand

	ttftMu sync.Mutex
	ttft   map[string]float64 // name -> EWMA in ms; absent until first sample
}

// New builds a router over deps with one breaker per deployment.
func New(deps []config.Deployment, newBreaker func() *breaker.Breaker, rnd *rand.Rand, policy Policy) *Router {
	r := &Router{
		policy: policy,
		byName: make(map[string]*entry, len(deps)),
		rnd:    rnd,
		ttft:   map[string]float64{},
	}
	for _, d := range deps {
		e := &entry{dep: d, br: newBreaker()}
		r.entries = append(r.entries, e)
		r.byName[d.Name] = e
	}
	return r
}

// Candidates returns the deployments serving model, in configuration order.
func (r *Router) Candidates(model string) []config.Deployment {
	var out []config.Deployment
	for _, e := range r.entries {
		if e.dep.Model == model {
			out = append(out, e.dep)
		}
	}
	return out
}

// Pick chooses a deployment for model that is not in exclude and whose
// breaker admits the request. The returned report func must be called with the
// attempt's outcome. Allow is only called on the deployment that is returned.
func (r *Router) Pick(model string, exclude map[string]bool) (config.Deployment, func(breaker.Outcome, time.Duration), error) {
	known := false
	var avail []*entry
	for _, e := range r.entries {
		if e.dep.Model != model {
			continue
		}
		known = true
		if !exclude[e.dep.Name] {
			avail = append(avail, e)
		}
	}
	if !known {
		return config.Deployment{}, nil, ErrUnknownModel
	}
	for len(avail) > 0 {
		i := r.choose(avail)
		e := avail[i]
		if report, ok := e.br.Allow(); ok {
			return e.dep, report, nil
		}
		avail = append(avail[:i:i], avail[i+1:]...)
	}
	return config.Deployment{}, nil, ErrNoHealthy
}

// choose returns the index in es of the next deployment to try.
func (r *Router) choose(es []*entry) int {
	all := make([]int, len(es))
	for i := range all {
		all[i] = i
	}
	if r.policy != EWMA {
		return all[r.weighted(es, all)]
	}
	// Deployments without samples first; otherwise the lowest EWMA. Ties are
	// broken by weight.
	r.ttftMu.Lock()
	var best []int
	bestV := 0.0
	unsampled := false
	for i, e := range es {
		v, ok := r.ttft[e.dep.Name]
		switch {
		case !ok && !unsampled:
			unsampled = true
			best = []int{i}
		case !ok:
			best = append(best, i)
		case unsampled:
			// an unsampled deployment already wins
		case len(best) == 0 || v < bestV:
			best, bestV = []int{i}, v
		case v == bestV:
			best = append(best, i)
		}
	}
	r.ttftMu.Unlock()
	return best[r.weighted(es, best)]
}

// weighted returns a position in idx chosen at random by weight.
func (r *Router) weighted(es []*entry, idx []int) int {
	if len(idx) == 1 {
		return 0
	}
	total := 0
	for _, i := range idx {
		total += weightOf(es[i])
	}
	r.rndMu.Lock()
	n := r.rnd.Intn(total)
	r.rndMu.Unlock()
	for pos, i := range idx {
		n -= weightOf(es[i])
		if n < 0 {
			return pos
		}
	}
	return len(idx) - 1
}

func weightOf(e *entry) int {
	if e.dep.Weight < 1 {
		return 1
	}
	return e.dep.Weight
}

// ObserveTTFT folds one time-to-first-token sample into the deployment's EWMA.
func (r *Router) ObserveTTFT(name string, d time.Duration) {
	if _, ok := r.byName[name]; !ok {
		return
	}
	ms := float64(d) / float64(time.Millisecond)
	r.ttftMu.Lock()
	defer r.ttftMu.Unlock()
	if prev, ok := r.ttft[name]; ok {
		ms = ewmaAlpha*ms + (1-ewmaAlpha)*prev
	}
	r.ttft[name] = ms
}

// Snapshot reports every deployment in configuration order.
func (r *Router) Snapshot() []DeploymentStatus {
	out := make([]DeploymentStatus, 0, len(r.entries))
	r.ttftMu.Lock()
	defer r.ttftMu.Unlock()
	for _, e := range r.entries {
		out = append(out, DeploymentStatus{
			Name:       e.dep.Name,
			Model:      e.dep.Model,
			Weight:     e.dep.Weight,
			Breaker:    e.br.Snapshot(),
			EWMATTFTms: r.ttft[e.dep.Name],
		})
	}
	return out
}
