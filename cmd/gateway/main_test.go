package main

import (
	"net/http"
	"testing"
)

func TestHTTPServerTimeouts(t *testing.T) {
	srv := newHTTPServer(":0", http.NotFoundHandler())
	if srv.IdleTimeout <= 0 {
		t.Fatal("IdleTimeout unset: idle keep-alive connections are held forever")
	}
	if srv.ReadHeaderTimeout <= 0 {
		t.Fatal("ReadHeaderTimeout unset")
	}
	// A ReadTimeout would cancel streaming request contexts when it expires.
	if srv.ReadTimeout != 0 || srv.WriteTimeout != 0 {
		t.Fatalf("ReadTimeout=%v WriteTimeout=%v, want 0 for long streams", srv.ReadTimeout, srv.WriteTimeout)
	}
}
