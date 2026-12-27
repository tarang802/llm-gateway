package proxy

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/tarang802/llm-gateway/internal/upstream"
)

func TestSpliceOverlap(t *testing.T) {
	s := "0123456789"
	cases := []struct {
		name, sent, cont string
		bound            int
		want             string
	}{
		{"partial overlap", "tok0001 tok0002 ", "tok0002 tok0003 ", 200, "tok0003 "},
		{"no overlap", "ab", "cd", 200, "cd"},
		{"full overlap", "tok0001 ", "tok0001 ", 200, ""},
		{"overlap longer than bound", s, s + "x", 3, s + "x"},
		{"empty sent", "", "abc", 200, "abc"},
		{"empty continuation", "abc", "", 200, ""},
		{"longest suffix wins", "aaa", "aaab", 200, "b"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Splice(c.sent, c.cont, c.bound); got != c.want {
				t.Fatalf("Splice(%q, %q, %d) = %q, want %q", c.sent, c.cont, c.bound, got, c.want)
			}
		})
	}
}

// listSource replays chunks then returns end.
type listSource struct {
	chunks []upstream.Chunk
	end    error
}

func (l *listSource) Next() (upstream.Chunk, error) {
	if len(l.chunks) == 0 {
		return upstream.Chunk{}, l.end
	}
	c := l.chunks[0]
	l.chunks = l.chunks[1:]
	return c, nil
}

func (l *listSource) Close() {}

func content(id, text string) upstream.Chunk {
	b, _ := json.Marshal(map[string]any{
		"id": id, "object": "chat.completion.chunk",
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": text}, "finish_reason": nil}},
	})
	return upstream.Chunk{Data: b, Text: text}
}

func TestSpliceSourceSynthesizesOneChunk(t *testing.T) {
	role := upstream.Chunk{Data: []byte(`{"id":"c","choices":[{"index":0,"delta":{"role":"assistant"}}]}`)}
	usage := upstream.Chunk{Data: []byte(`{"id":"c","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4}}`),
		Usage: &upstream.Usage{PromptTokens: 3, CompletionTokens: 4}}
	src := &listSource{end: io.EOF, chunks: []upstream.Chunk{
		role,
		content("c", "tok0002 "), content("c", "tok0003 "), content("c", "tok0004 "),
		content("c", "tok0005 "), usage,
	}}
	// bound 16: buffering stops once "tok0002 tok0003 " (16 chars) is in hand.
	ss := newSpliceSource(src, "tok0001 tok0002 ", 16, -1)
	var got []upstream.Chunk
	for {
		c, err := ss.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, c)
	}
	if len(got) != 4 {
		t.Fatalf("got %d chunks, want 4 (synth, tok0004, tok0005, usage): %+v", len(got), got)
	}
	if got[0].Text != "tok0003 " {
		t.Fatalf("synth text %q", got[0].Text)
	}
	var m struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Choices []struct {
			Index int `json:"index"`
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(got[0].Data, &m); err != nil {
		t.Fatalf("synth json: %v: %s", err, got[0].Data)
	}
	if m.ID != "c" || m.Object != "chat.completion.chunk" || len(m.Choices) != 1 || m.Choices[0].Delta.Content != "tok0003 " {
		t.Fatalf("synth chunk = %s", got[0].Data)
	}
	if got[1].Text != "tok0004 " || got[2].Text != "tok0005 " || got[3].Usage == nil {
		t.Fatalf("tail = %+v", got[1:])
	}
	var all strings.Builder
	for _, c := range got {
		all.WriteString(c.Text)
	}
	if all.String() != "tok0003 tok0004 tok0005 " {
		t.Fatalf("emitted %q", all.String())
	}
}

func TestSpliceSourceShortStream(t *testing.T) {
	// The stream ends before bound chars arrive: splice at the end.
	src := &listSource{end: io.EOF, chunks: []upstream.Chunk{content("c", "tok0002 "), content("c", "tok0003 ")}}
	ss := newSpliceSource(src, "tok0001 tok0002 ", 200, -1)
	c, err := ss.Next()
	if err != nil || c.Text != "tok0003 " {
		t.Fatalf("first = %+v, %v", c, err)
	}
	if _, err := ss.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestSpliceSourceErrorDropsBuffer(t *testing.T) {
	boom := io.ErrUnexpectedEOF
	src := &listSource{end: boom, chunks: []upstream.Chunk{content("c", "tok0003 ")}}
	ss := newSpliceSource(src, "tok0001 tok0002 ", 200, -1)
	if _, err := ss.Next(); err != boom {
		t.Fatalf("want %v, got %v", boom, err)
	}
}
