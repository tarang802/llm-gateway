// Package sse implements a minimal Server-Sent Events reader and writer.
package sse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// ErrMalformed is returned for an over-long line or a line that is neither a
// comment nor a "field: value" pair.
var ErrMalformed = errors.New("sse: malformed stream")

// Event is one SSE frame. Multi-line data is joined with "\n".
type Event struct {
	Name string
	Data []byte
}

// Reader parses an SSE stream frame by frame.
type Reader struct {
	br      *bufio.Reader
	maxLine int
}

// NewReader returns a Reader that rejects lines longer than maxLine bytes
// (excluding the line terminator).
func NewReader(r io.Reader, maxLine int) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, maxLine+2), maxLine: maxLine}
}

// readLine returns the next line without its terminator. At EOF it returns
// any trailing unterminated bytes together with io.EOF.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, ErrMalformed
	}
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if len(line) > r.maxLine {
		return nil, ErrMalformed
	}
	return line, err
}

// Next returns the next event with data. It returns io.EOF at a clean end of
// stream and io.ErrUnexpectedEOF if the stream ends mid-frame.
func (r *Reader) Next() (Event, error) {
	var (
		name    string
		data    []byte
		hasData bool
		partial bool
	)
	for {
		line, err := r.readLine()
		if err != nil && !errors.Is(err, io.EOF) {
			return Event{}, err
		}
		eof := err != nil
		if len(line) == 0 {
			if eof {
				if partial {
					return Event{}, io.ErrUnexpectedEOF
				}
				return Event{}, io.EOF
			}
			if hasData {
				return Event{Name: name, Data: data}, nil
			}
			name, partial = "", false
			continue
		}
		if line[0] != ':' {
			field, value, ok := bytes.Cut(line, []byte{':'})
			if !ok {
				return Event{}, ErrMalformed
			}
			value = bytes.TrimPrefix(value, []byte(" "))
			switch string(field) {
			case "data":
				if hasData {
					data = append(data, '\n')
				}
				data = append(data, value...)
				hasData = true
				partial = true
			case "event":
				name = string(value)
				partial = true
			}
		}
		if eof {
			if partial {
				return Event{}, io.ErrUnexpectedEOF
			}
			return Event{}, io.EOF
		}
	}
}
