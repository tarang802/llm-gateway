// Command fakeprovider runs the deterministic fake streaming provider as a
// standalone HTTP server for experiments.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/tarang802/llm-gateway/internal/fakeprovider"
)

func main() {
	var o fakeprovider.Options
	addr := flag.String("addr", ":9000", "listen address")
	flag.DurationVar(&o.Latency, "latency", 0, "delay before the response")
	flag.Float64Var(&o.TokensPerSec, "tokens-per-sec", 0, "token rate (0 = unthrottled)")
	flag.Float64Var(&o.Rate429, "429-rate", 0, "probability of a 429 response")
	flag.Float64Var(&o.Rate5xx, "5xx-rate", 0, "probability of a 503 response")
	flag.IntVar(&o.DropAfterK, "drop-after-k", 0, "abort the connection after k content chunks")
	flag.BoolVar(&o.Garble, "garble", false, "emit one malformed frame")
	flag.BoolVar(&o.Empty, "empty", false, "emit usage and [DONE] with no content")
	flag.Int64Var(&o.Seed, "seed", 1, "RNG seed for fault decisions")
	flag.DurationVar(&o.RetryAfter, "retry-after", 0, "Retry-After on 429 responses")
	flag.IntVar(&o.ContinueOverlap, "continue-overlap", 0, "on a continuation, re-emit the last k tokens of the assistant prefix first")
	flag.BoolVar(&o.RestartNumbering, "restart-numbering", false, "on a continuation, number from tok0001 again")
	flag.Parse()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           fakeprovider.New(o),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("fakeprovider listening on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}
