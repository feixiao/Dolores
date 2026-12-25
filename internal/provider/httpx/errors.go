// Package httpx provides shared HTTP/SSE/WebSocket streaming utilities, typed provider
// errors, connection pooling, timeouts, response size limits, and log sanitization.
package httpx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
)

var (
	ErrCanceled            = errors.New("provider request canceled")
	ErrTimeout             = errors.New("provider request timed out")
	ErrRateLimited         = errors.New("provider rate limited")
	ErrAuth                = errors.New("provider authentication failed")
	ErrInvalidResponse     = errors.New("provider invalid response")
	ErrResponseTooLarge    = errors.New("provider response exceeded max size")
	ErrProviderUnavailable = errors.New("provider unavailable")
)

// ProviderError wraps upstream provider failures with structured retryability and sentinel cause.
type ProviderError struct {
	Provider   string
	Operation  string
	StatusCode int
	Code       string
	Message    string
	Retryable  bool
	Err        error
}

func (e *ProviderError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("%s %s failed (status=%d retryable=%t): %s", e.Provider, e.Operation, e.StatusCode, e.Retryable, e.Message)
	}
	if e.Err != nil {
		return fmt.Sprintf("%s %s failed (retryable=%t): %s: %v", e.Provider, e.Operation, e.Retryable, e.Message, e.Err)
	}
	return fmt.Sprintf("%s %s failed (retryable=%t): %s", e.Provider, e.Operation, e.Retryable, e.Message)
}

func (e *ProviderError) Unwrap() error {
	return e.Err
}

// IsRetryable reports whether err is a transient provider failure safe to retry.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var pe *ProviderError
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	return false
}

// ClassifyHTTPStatus builds a typed ProviderError from a non-2xx HTTP status code.
func ClassifyHTTPStatus(provider, op string, status int, bodySnippet string) *ProviderError {
	clean := SanitizeString(bodySnippet)
	if len(clean) > 256 {
		clean = clean[:256] + "..."
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return &ProviderError{
			Provider:   provider,
			Operation:  op,
			StatusCode: status,
			Code:       "auth_error",
			Message:    clean,
			Retryable:  false,
			Err:        ErrAuth,
		}
	case status == http.StatusTooManyRequests:
		return &ProviderError{
			Provider:   provider,
			Operation:  op,
			StatusCode: status,
			Code:       "rate_limited",
			Message:    clean,
			Retryable:  true,
			Err:        ErrRateLimited,
		}
	case status == http.StatusRequestTimeout || status == http.StatusGatewayTimeout:
		return &ProviderError{
			Provider:   provider,
			Operation:  op,
			StatusCode: status,
			Code:       "timeout",
			Message:    clean,
			Retryable:  true,
			Err:        ErrTimeout,
		}
	case status >= 500:
		return &ProviderError{
			Provider:   provider,
			Operation:  op,
			StatusCode: status,
			Code:       "upstream_5xx",
			Message:    clean,
			Retryable:  true,
			Err:        ErrProviderUnavailable,
		}
	default:
		return &ProviderError{
			Provider:   provider,
			Operation:  op,
			StatusCode: status,
			Code:       "bad_request",
			Message:    clean,
			Retryable:  false,
			Err:        ErrInvalidResponse,
		}
	}
}

// WrapTransportError converts context/net errors into a typed ProviderError.
func WrapTransportError(provider, op string, err error) *ProviderError {
	if err == nil {
		return nil
	}
	var existing *ProviderError
	if errors.As(err, &existing) {
		return existing
	}
	if errors.Is(err, context.Canceled) {
		return &ProviderError{
			Provider:  provider,
			Operation: op,
			Code:      "canceled",
			Message:   "request canceled",
			Retryable: false,
			Err:       ErrCanceled,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &ProviderError{
			Provider:  provider,
			Operation: op,
			Code:      "timeout",
			Message:   "request deadline exceeded",
			Retryable: true,
			Err:       ErrTimeout,
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &ProviderError{
			Provider:  provider,
			Operation: op,
			Code:      "net_timeout",
			Message:   SanitizeString(err.Error()),
			Retryable: true,
			Err:       ErrTimeout,
		}
	}
	return &ProviderError{
		Provider:  provider,
		Operation: op,
		Code:      "transport_error",
		Message:   SanitizeString(err.Error()),
		Retryable: true,
		Err:       ErrProviderUnavailable,
	}
}
