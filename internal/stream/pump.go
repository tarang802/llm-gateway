// Package stream moves chunks from an upstream source to a client sink
// through a bounded channel, so a slow client applies backpressure to the
// upstream read instead of growing memory.
package stream

import (
	"context"
	"errors"
	"io"

	"github.com/tarang802/llm-gateway/internal/upstream"
)

// ErrSlowClient marks a sink failure caused by the client not draining its
// connection before the write deadline.
var ErrSlowClient = errors.New("stream: client too slow")

// Source produces chunks. Next returns io.EOF after the last chunk. Close
// must make a blocked Next return promptly; it may be called from any
// goroutine.
type Source interface {
	Next() (upstream.Chunk, error)
	Close()
}

// Sink writes and flushes one chunk to the client, applying the write
// deadline.
type Sink interface {
	Send(upstream.Chunk) error
}

// Options configures Pump.
type Options struct {
	ChanSize int // capacity of the reader-to-writer channel; values < 1 mean 1
	HoldBack int // > 0: buffer the first HoldBack chunks and flush them together
}

// Result describes how a Pump run ended.
type Result struct {
	Flushed int             // chunks successfully sent to the sink
	Text    string          // concatenated Text of flushed chunks
	Usage   *upstream.Usage // last non-nil Usage seen from the source, flushed or not
	SrcErr  error           // source failure other than io.EOF; ctx.Err() if ctx ended the run
	SinkErr error           // sink failure
}

// Pump copies src to sink. A reader goroutine fills a bounded channel and the
// calling goroutine drains it into the sink. Pump returns when the source
// ends, the source fails, the sink fails or ctx is done, and always closes the
// source and waits for the reader goroutine to exit first.
func Pump(ctx context.Context, src Source, sink Sink, opts Options) Result {
	size := opts.ChanSize
	if size < 1 {
		size = 1
	}
	ch := make(chan upstream.Chunk, size)
	stop := make(chan struct{})
	done := make(chan struct{})

	// Written by the reader goroutine; read only after <-done.
	var (
		srcErr error
		usage  *upstream.Usage
	)
	go func() {
		defer close(done)
		defer close(ch)
		for {
			c, err := src.Next()
			if err != nil {
				if err != io.EOF {
					srcErr = err
				}
				return
			}
			if c.Usage != nil {
				u := *c.Usage
				usage = &u
			}
			select {
			case ch <- c:
			case <-stop:
				return
			}
		}
	}()

	var (
		res     Result
		text    []byte
		held    []upstream.Chunk
		stopped bool // we ended the run before the reader finished
	)
	send := func(c upstream.Chunk) bool {
		if err := sink.Send(c); err != nil {
			res.SinkErr = err
			return false
		}
		res.Flushed++
		text = append(text, c.Text...)
		return true
	}
	flushHeld := func() bool {
		for _, c := range held {
			if !send(c) {
				return false
			}
		}
		held = nil
		return true
	}

loop:
	for {
		select {
		case c, ok := <-ch:
			if !ok {
				break loop
			}
			if opts.HoldBack > 0 && res.Flushed == 0 {
				held = append(held, c)
				if len(held) < opts.HoldBack {
					continue
				}
				if !flushHeld() {
					stopped = true
					break loop
				}
				continue
			}
			if !send(c) {
				stopped = true
				break loop
			}
		case <-ctx.Done():
			stopped = true
			break loop
		}
	}

	if stopped {
		close(stop)
		src.Close()
	}
	<-done
	if !stopped {
		src.Close()
	}

	res.Usage = usage
	switch {
	case res.SinkErr != nil:
	case stopped:
		res.SrcErr = ctx.Err()
	default:
		res.SrcErr = srcErr
		// A clean end releases a short held-back prefix; a failed one drops it.
		if srcErr == nil && len(held) > 0 && ctx.Err() == nil {
			flushHeld()
		}
	}
	res.Text = string(text)
	return res
}
