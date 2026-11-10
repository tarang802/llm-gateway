// Command concurrency ramps to many concurrent slow streams against the
// running cmd/gateway binary (started by run.sh, model gpt-slow: one token
// per second) and samples the gateway's /metrics every second for the peak
// of gateway_active_streams and the heap in use at that peak. It is the Go
// counterpart of k6/concurrency.js, without the container network path.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tarang802/llm-gateway/experiments/internal/xp"
)

var (
	gwURL  = flag.String("gateway", "http://127.0.0.1:8080", "gateway base URL")
	key    = flag.String("key", os.Getenv("GATEWAY_KEY"), "gateway API key (default $GATEWAY_KEY)")
	target = flag.Int("streams", 5000, "peak concurrent streams")
	ramp   = flag.Duration("ramp", 60*time.Second, "time to reach the peak")
	tokens = flag.Int("tokens", 60, "tokens per stream (at 1 token/s)")
)

func main() {
	flag.Parse()
	if *key == "" {
		xp.Die("-key or GATEWAY_KEY is required")
	}
	ctx := context.Background()
	hc := xp.Client()
	body := fmt.Sprintf(`{"model":"gpt-slow","stream":true,"max_tokens":%d,"messages":[{"role":"user","content":"Count slowly."}]}`, *tokens)

	_, idleHeap, err := scrape()
	if err != nil {
		xp.Die("metrics: %v", err)
	}
	var (
		mu       sync.Mutex
		outcomes = map[string]int{}
		firstErr string
		wg       sync.WaitGroup
	)
	done := make(chan struct{})
	var peak, heapAtPeak float64
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
			}
			a, h, err := scrape()
			if err == nil && a > peak {
				peak, heapAtPeak = a, h
			}
		}
	}()
	step := *ramp / time.Duration(*target)
	start := time.Now()
	for i := 0; i < *target; i++ {
		time.Sleep(time.Until(start.Add(time.Duration(i) * step)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := xp.Stream(ctx, hc, *gwURL+"/v1/chat/completions", *key, body)
			var o string
			switch {
			case r.OK():
				o = "completed"
			case r.Err != nil && r.Status == 0:
				o = "transport error"
				mu.Lock()
				if firstErr == "" {
					firstErr = r.Err.Error()
				}
				mu.Unlock()
			case r.Status != 200:
				o = fmt.Sprintf("HTTP %d", r.Status)
			case r.ErrFrame:
				o = "error frame"
			default:
				o = "ended without [DONE]"
			}
			mu.Lock()
			outcomes[o]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(done)

	var parts []string
	for k, v := range outcomes {
		parts = append(parts, fmt.Sprintf("%s %d", k, v))
	}
	fmt.Println(xp.Header())
	fmt.Println()
	fmt.Printf("Go driver on the same host over loopback against the cmd/gateway binary. Starts one stream every %v until %d are open "+
		"(ramp %v); each stream lasts about %d s (the slow fake provider emits 1 token/s). /metrics is scraped every second; "+
		"the row is the sample with the most active streams. Heap idle is the scrape before the ramp.\n\n",
		step, *target, *ramp, *tokens)
	fmt.Print(xp.Table([]string{"streams opened", "peak gateway_active_streams", "heap in use at peak (MiB)", "heap / active stream (KiB)",
		"heap idle (MiB)", "(heap − idle) / active stream (KiB)", "outcomes"},
		[][]string{{fmt.Sprint(*target), xp.F(peak, 0), xp.F(heapAtPeak/(1<<20), 1), xp.F(heapAtPeak/peak/1024, 1),
			xp.F(idleHeap/(1<<20), 1), xp.F((heapAtPeak-idleHeap)/peak/1024, 1), strings.Join(parts, ", ")}}))
	if firstErr != "" {
		fmt.Printf("\nFirst transport error: `%s`\n", firstErr)
	}
}

func scrape() (active, heap float64, err error) {
	resp, err := http.Get(*gwURL + "/metrics")
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<16), 1<<20)
	for sc.Scan() {
		name, val, ok := strings.Cut(sc.Text(), " ")
		if !ok {
			continue
		}
		v, perr := strconv.ParseFloat(val, 64)
		if perr != nil {
			continue
		}
		switch name {
		case "gateway_active_streams":
			active = v
		case "go_memstats_heap_inuse_bytes":
			heap = v
		}
	}
	return active, heap, sc.Err()
}
