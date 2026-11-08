package sse

import (
	"bytes"
	"fmt"
	"net/http"
	"time"
)

// Writer writes SSE frames to an http.ResponseWriter.
type Writer struct {
	w  http.ResponseWriter
	rc *http.ResponseController
}

// NewWriter wraps w. Frames are not flushed until Flush is called.
func NewWriter(w http.ResponseWriter) *Writer {
	return &Writer{w: w, rc: http.NewResponseController(w)}
}

// WriteData writes a data-only frame.
func (w *Writer) WriteData(data []byte) error { return w.write("", data) }

// WriteEvent writes a named frame.
func (w *Writer) WriteEvent(name string, data []byte) error { return w.write(name, data) }

// WriteDone writes the terminal "data: [DONE]" frame.
func (w *Writer) WriteDone() error { return w.write("", []byte("[DONE]")) }

func (w *Writer) write(name string, data []byte) error {
	var buf bytes.Buffer
	if name != "" {
		buf.WriteString("event: ")
		buf.WriteString(name)
		buf.WriteByte('\n')
	}
	for _, line := range bytes.Split(data, []byte("\n")) {
		buf.WriteString("data: ")
		buf.Write(line)
		buf.WriteByte('\n')
	}
	buf.WriteByte('\n')
	if _, err := w.w.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("sse: write frame: %w", err)
	}
	return nil
}

// Flush pushes buffered frames to the client.
func (w *Writer) Flush() error {
	if err := w.rc.Flush(); err != nil {
		return fmt.Errorf("sse: flush: %w", err)
	}
	return nil
}

// SetWriteDeadline sets the write deadline for subsequent writes.
func (w *Writer) SetWriteDeadline(t time.Time) error {
	if err := w.rc.SetWriteDeadline(t); err != nil {
		return fmt.Errorf("sse: set write deadline: %w", err)
	}
	return nil
}
