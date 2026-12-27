package proxy

import (
	"encoding/json"
	"io"
	"strings"

	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

// Splice returns the part of continuation to emit after text the client has
// already seen: it removes the longest suffix of sent, at most bound bytes,
// that is also a prefix of continuation. Matching is bytewise; because both
// strings are valid UTF-8, a match never ends inside a rune of continuation.
func Splice(sent, continuation string, bound int) string {
	k := min(bound, len(sent), len(continuation))
	for ; k > 0; k-- {
		if sent[len(sent)-k:] == continuation[:k] {
			return continuation[k:]
		}
	}
	return continuation
}

// spliceSource wraps a continuation stream so it joins the text the client
// already has without overlap. It reads ahead until bound bytes of content
// arrived or the stream ended, splices once, emits the remainder as one
// synthesized chunk, and then passes later chunks through unchanged.
// Role-only and other empty chunks that precede the first content chunk are
// dropped unless they carry usage.
//
// With left >= 0 at most that many content chunks' worth of text comes out.
// Text past it is dropped, but the stream is still read to its end: that is
// where the finish reason and the usage to settle on arrive.
type spliceSource struct {
	src   stream.Source
	sent  string
	bound int
	left  int // content chunks still allowed; -1 means no limit

	resolved bool
	queue    []upstream.Chunk
	err      error // returned once the queue is drained
}

func newSpliceSource(src stream.Source, sent string, bound, limit int) *spliceSource {
	return &spliceSource{src: src, sent: sent, bound: bound, left: limit}
}

func (s *spliceSource) Next() (upstream.Chunk, error) {
	if !s.resolved {
		s.resolve()
	}
	if len(s.queue) > 0 {
		c := s.queue[0]
		s.queue = s.queue[1:]
		return c, nil
	}
	if s.err != nil {
		return upstream.Chunk{}, s.err
	}
	for {
		c, err := s.src.Next()
		if err != nil || c.Text == "" || s.left < 0 {
			return c, err
		}
		if s.left > 0 {
			s.left--
			return c, nil
		}
		if c.Usage != nil {
			return synthesize(c, ""), nil
		}
	}
}

func (s *spliceSource) Close() { s.src.Close() }

func (s *spliceSource) resolve() {
	s.resolved = true
	var (
		first *upstream.Chunk
		text  strings.Builder
		ends  []int            // offset in text where each content chunk ends
		tail  []upstream.Chunk // non-content chunks to forward after the splice
	)
	for text.Len() < s.bound {
		c, err := s.src.Next()
		if err != nil {
			s.err = err
			if err != io.EOF {
				return // failed before the splice point: emit nothing
			}
			break
		}
		if c.Text == "" {
			if first != nil || c.Usage != nil {
				tail = append(tail, c)
			}
			continue
		}
		if first == nil {
			cc := c
			first = &cc
		}
		text.WriteString(c.Text)
		ends = append(ends, text.Len())
	}
	if first != nil {
		rem := Splice(s.sent, text.String(), s.bound)
		if rem = s.trim(rem, text.Len()-len(rem), ends); rem != "" {
			s.queue = append(s.queue, synthesize(*first, rem))
		}
	}
	s.queue = append(s.queue, tail...)
}

// trim cuts rem, the window's text from offset cut on, to the chunks still
// allowed and counts them. ends holds the window's chunk ends.
func (s *spliceSource) trim(rem string, cut int, ends []int) string {
	if s.left < 0 {
		return rem
	}
	for _, end := range ends {
		if end <= cut {
			continue // removed as overlap
		}
		if s.left--; s.left == 0 {
			return rem[:end-cut]
		}
	}
	return rem
}

// synthesize returns c with choices[0].delta.content replaced by text, keeping
// every other field of the provider's JSON.
func synthesize(c upstream.Chunk, text string) upstream.Chunk {
	out := upstream.Chunk{Text: text, Usage: c.Usage, Data: c.Data}
	var top map[string]json.RawMessage
	if json.Unmarshal(c.Data, &top) != nil {
		return out
	}
	var choices []map[string]json.RawMessage
	if json.Unmarshal(top["choices"], &choices) != nil || len(choices) == 0 {
		return out
	}
	var delta map[string]json.RawMessage
	if json.Unmarshal(choices[0]["delta"], &delta) != nil || delta == nil {
		delta = map[string]json.RawMessage{}
	}
	var err error
	if delta["content"], err = json.Marshal(text); err != nil {
		return out
	}
	if choices[0]["delta"], err = json.Marshal(delta); err != nil {
		return out
	}
	if top["choices"], err = json.Marshal(choices); err != nil {
		return out
	}
	if data, err := json.Marshal(top); err == nil {
		out.Data = data
	}
	return out
}
