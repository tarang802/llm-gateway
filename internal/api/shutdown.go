package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

// settleTimeout bounds the budget Settle or Release that ends every request.
// It runs on a context detached from the request, so a client that hangs up
// cannot skip it, but a hung store cannot hold a handler (and a shutdown
// drain) forever either.
const settleTimeout = 5 * time.Second

// Serve accepts connections on ln until ctx is done, then shuts srv down in
// two steps. First it stops accepting and gives in-flight requests up to
// grace to finish. Requests still running after that, typically long
// streams, have their contexts cancelled: they end as if the client had
// gone, and their handlers settle or release the budget reservation. Serve
// waits for those handlers before returning, so the caller can close Redis
// and Postgres afterwards. Serve sets srv.BaseContext.
func Serve(ctx context.Context, srv *http.Server, ln net.Listener, grace time.Duration) error {
	base, cancelRequests := context.WithCancel(context.Background())
	defer cancelRequests()
	srv.BaseContext = func(net.Listener) context.Context { return base }

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}

	dctx, dcancel := context.WithTimeout(context.Background(), grace)
	defer dcancel()
	if err := srv.Shutdown(dctx); err == nil {
		return nil
	}
	cancelRequests()
	// Cancelled handlers only have to settle: settleTimeout plus a margin.
	sctx, scancel := context.WithTimeout(context.Background(), settleTimeout+5*time.Second)
	defer scancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("shutdown: requests still running after cancellation: %w", err)
	}
	return nil
}
