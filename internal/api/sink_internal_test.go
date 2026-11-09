package api

import (
	"errors"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/tarang802/llm-gateway/internal/stream"
	"github.com/tarang802/llm-gateway/internal/upstream"
)

type timeoutWriter struct {
	*httptest.ResponseRecorder
	err error
}

func (w timeoutWriter) Write([]byte) (int, error) { return 0, w.err }

func TestSSESinkMapsDeadlineToErrSlowClient(t *testing.T) {
	s := newSSESink(timeoutWriter{httptest.NewRecorder(), os.ErrDeadlineExceeded}, time.Second)
	err := s.Send(upstream.Chunk{Data: []byte("{}")})
	if !errors.Is(err, stream.ErrSlowClient) {
		t.Fatalf("err = %v, want ErrSlowClient", err)
	}
	s = newSSESink(timeoutWriter{httptest.NewRecorder(), errors.New("broken pipe")}, time.Second)
	if err := s.Send(upstream.Chunk{Data: []byte("{}")}); err == nil || errors.Is(err, stream.ErrSlowClient) {
		t.Fatalf("plain write error must not be ErrSlowClient: %v", err)
	}
}
