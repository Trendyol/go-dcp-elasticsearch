package bulk

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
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
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}

	// Unwrap *url.Error first so permanent errors (e.g. context.Canceled, x509 errors)
	// wrapped in *url.Error do not falsely satisfy net.Error.
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return isRetryableTransportErr(urlErr.Err)
	}

	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}

	// fasthttp exposes these transient failures as sentinel errors that do not
	// implement net.Error (ErrTimeout implements only Timeout() bool).
	if errors.Is(err, fasthttp.ErrConnectionClosed) ||
		errors.Is(err, fasthttp.ErrNoFreeConns) ||
		errors.Is(err, fasthttp.ErrDialTimeout) ||
		errors.Is(err, fasthttp.ErrTLSHandshakeTimeout) ||
		errors.Is(err, fasthttp.ErrTimeout) {
		return true
	}

	var timeoutErr interface{ Timeout() bool }
	if errors.As(err, &timeoutErr) && timeoutErr.Timeout() {
		return true
	}

	var netErr net.Error
	return errors.As(err, &netErr)
}

func randomDurationUpTo(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return limit / 2
	}
	return time.Duration(binary.LittleEndian.Uint64(buf[:]) % (uint64(limit) + 1))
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
	return randomDurationUpTo(backoff)
}
