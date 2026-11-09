package sse

import (
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func next(t *testing.T, in string, maxLine int) (Event, error) {
	t.Helper()
	return NewReader(strings.NewReader(in), maxLine).Next()
}

func TestReaderMultiLineData(t *testing.T) {
	ev, err := next(t, "data: a\ndata: b\n\n", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Data) != "a\nb" {
		t.Fatalf("Data = %q", ev.Data)
	}
}

func TestReaderCRLF(t *testing.T) {
	ev, err := next(t, "data: a\r\ndata: b\r\n\r\n", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Data) != "a\nb" {
		t.Fatalf("Data = %q", ev.Data)
	}
}

func TestReaderComment(t *testing.T) {
	ev, err := next(t, ": ping\n\ndata: x\n\n", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Data) != "x" {
		t.Fatalf("Data = %q", ev.Data)
	}
}

func TestReaderEventName(t *testing.T) {
	ev, err := next(t, "event: error\ndata: {}\n\n", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Name != "error" || string(ev.Data) != "{}" {
		t.Fatalf("got %+v", ev)
	}
}

func TestReaderMalformed(t *testing.T) {
	_, err := next(t, "garbage\n\n", 1024)
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v", err)
	}
}

func TestReaderLongLine(t *testing.T) {
	_, err := next(t, "data: "+strings.Repeat("x", 500)+"\n\n", 64)
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("err = %v", err)
	}
}

func TestReaderNoSpaceAndUnknownFields(t *testing.T) {
	ev, err := next(t, "id: 7\nretry: 100\ndata:x\n\n", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if string(ev.Data) != "x" {
		t.Fatalf("Data = %q", ev.Data)
	}
}

func TestReaderSequenceAndEOF(t *testing.T) {
	r := NewReader(strings.NewReader("data: 1\n\n\n\ndata: [DONE]\n\n"), 1024)
	for _, want := range []string{"1", "[DONE]"} {
		ev, err := r.Next()
		if err != nil || string(ev.Data) != want {
			t.Fatalf("got %q, %v want %q", ev.Data, err, want)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("err = %v", err)
	}
}

func TestReaderPartialFrameEOF(t *testing.T) {
	_, err := next(t, "data: a\n", 1024)
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v", err)
	}
}

func TestWriterFormat(t *testing.T) {
	rec := httptest.NewRecorder()
	w := NewWriter(rec)
	if err := w.WriteData([]byte(`{"x":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteDone(); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "data: {\"x\":1}\n\ndata: [DONE]\n\n"
	if got := rec.Body.String(); got != want {
		t.Fatalf("body = %q", got)
	}
	if !rec.Flushed {
		t.Fatal("not flushed")
	}

	rec = httptest.NewRecorder()
	w = NewWriter(rec)
	if err := w.WriteEvent("error", []byte(`{"error":{}}`)); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.Body.String(), "event: error\ndata: {\"error\":{}}\n\n"; got != want {
		t.Fatalf("body = %q", got)
	}
}

func TestWriterMultiLineData(t *testing.T) {
	rec := httptest.NewRecorder()
	if err := NewWriter(rec).WriteData([]byte("a\nb")); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.Body.String(), "data: a\ndata: b\n\n"; got != want {
		t.Fatalf("body = %q", got)
	}
}

func TestReaderLongLineBeyondInitialBuffer(t *testing.T) {
	payload := strings.Repeat("x", 3*readBuf+17)
	ev, err := next(t, "data: "+payload+"\n\n", 1<<20)
	if err != nil || string(ev.Data) != payload {
		t.Fatalf("err=%v len=%d", err, len(ev.Data))
	}
	_, err = next(t, "data: "+strings.Repeat("x", 3*readBuf)+"\n\n", 2*readBuf)
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("over-long line: err = %v", err)
	}
}
