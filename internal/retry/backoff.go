package retry

import (
	"math/rand"
	"time"
)

// Backoff returns a full-jitter delay for the given retry index (0 for the
// first retry): a uniform draw from [0, min(cap, base<<attempt)). The caller
// owns rnd and must serialize access to it.
func Backoff(attempt int, base, cap time.Duration, rnd *rand.Rand) time.Duration {
	if base <= 0 || cap <= 0 {
		return 0
	}
	limit := cap
	if attempt < 0 {
		attempt = 0
	}
	// base<<attempt overflows for large attempts; once it would pass cap, cap wins.
	if attempt < 62 {
		if d := base << uint(attempt); d > 0 && d>>uint(attempt) == base && d < cap {
			limit = d
		}
	}
	return time.Duration(rnd.Int63n(int64(limit)))
}
