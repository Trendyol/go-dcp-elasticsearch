package bulk

import (
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"time"

	"github.com/valyala/fasthttp"
)

// isRetryableStatus reports whether an HTTP status code is configured as
// retryable.
func isRetryableStatus(status int, retryOn []int) bool {
	for _, s := range retryOn {
		if s == status {
			return true
		}
	}
	return false
}

// isRetryableTransportErr reports whether a transport-level error is transient
// and worth retrying (unexpected EOF, timeouts, connection/pool failures). It is
// intentionally conservative: unknown errors are treated as non-retryable.
func isRetryableTransportErr(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}

	// fasthttp exposes these transient failures as plain sentinel errors rather
	// than net.Error implementations.
	if errors.Is(err, fasthttp.ErrConnectionClosed) ||
		errors.Is(err, fasthttp.ErrNoFreeConns) ||
		errors.Is(err, fasthttp.ErrDialTimeout) ||
		errors.Is(err, fasthttp.ErrTLSHandshakeTimeout) {
		return true
	}

	var netErr net.Error
	return errors.As(err, &netErr)
}

// backoffDuration returns the wait before the given retry attempt (1-based)
// using exponential growth capped at maxInterval, with full jitter to avoid
// thundering herds across pods.
func backoffDuration(attempt int, initial, maxInterval time.Duration) time.Duration {
	if initial <= 0 || maxInterval <= 0 {
		return 0
	}
	if attempt < 1 {
		attempt = 1
	}

	backoff := initial
	if backoff > maxInterval {
		backoff = maxInterval
	}
	for i := 1; i < attempt && backoff < maxInterval; i++ {
		// Cap before doubling so a large InitialInterval * 2^attempt can't
		// overflow int64 into a negative duration.
		if backoff > maxInterval/2 {
			backoff = maxInterval
			break
		}
		backoff *= 2
	}

	// Full jitter: sleep a random duration in [0, backoff] without int64 overflow even at math.MaxInt64.
	return time.Duration(rand.Uint64N(uint64(backoff) + 1)) //nolint:gosec // Non-cryptographic jitter for retry backoff.
}
