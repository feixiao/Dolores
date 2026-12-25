package httpx

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/feixiao/Dolores/internal/observability"
)

// ClientConfig controls connection pooling, timeouts, bounded retries, and response size guardrails.
type ClientConfig struct {
	ProviderName     string
	ConnectTimeout   time.Duration
	FirstByteTimeout time.Duration
	RequestTimeout   time.Duration
	MaxResponseBytes int64
	MaxRetries       int           // default 2 when DisableRetry is false
	DisableRetry     bool          // disable automatic retries for non-idempotent callers
	RetryBaseBackoff time.Duration // default 50ms
	RetryMaxBackoff  time.Duration // default 500ms
	Metrics          *observability.Metrics
}

// Client is a pooled HTTP client safe for streaming (SSE / chunked audio) with
// separate connect, first-byte, and total request timeouts.
type Client struct {
	providerName     string
	httpClient       *http.Client
	connectTimeout   time.Duration
	firstByteTimeout time.Duration
	requestTimeout   time.Duration
	maxResponseBytes int64
	maxRetries       int
	retryBaseBackoff time.Duration
	retryMaxBackoff  time.Duration
	metrics          *observability.Metrics
}

func NewClient(cfg ClientConfig) *Client {
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 3 * time.Second
	}
	if cfg.FirstByteTimeout <= 0 {
		cfg.FirstByteTimeout = 5 * time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = 16 << 20
	}
	maxRetries := cfg.MaxRetries
	if cfg.DisableRetry {
		maxRetries = 0
	} else if maxRetries <= 0 {
		maxRetries = 2
	}
	baseBackoff := cfg.RetryBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 50 * time.Millisecond
	}
	maxBackoff := cfg.RetryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = 500 * time.Millisecond
	}
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   cfg.ConnectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ResponseHeaderTimeout: cfg.FirstByteTimeout,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &Client{
		providerName:     cfg.ProviderName,
		httpClient:       &http.Client{Transport: transport},
		connectTimeout:   cfg.ConnectTimeout,
		firstByteTimeout: cfg.FirstByteTimeout,
		requestTimeout:   cfg.RequestTimeout,
		maxResponseBytes: cfg.MaxResponseBytes,
		maxRetries:       maxRetries,
		retryBaseBackoff: baseBackoff,
		retryMaxBackoff:  maxBackoff,
		metrics:          cfg.Metrics,
	}
}

func (c *Client) ConnectTimeout() time.Duration   { return c.connectTimeout }
func (c *Client) FirstByteTimeout() time.Duration { return c.firstByteTimeout }
func (c *Client) RequestTimeout() time.Duration   { return c.requestTimeout }
func (c *Client) MaxResponseBytes() int64         { return c.maxResponseBytes }

// Do executes req with the configured RequestTimeout (layered on top of ctx).
// The caller MUST call cancel() after closing resp.Body.
func (c *Client) Do(ctx context.Context, op string, req *http.Request) (*http.Response, context.CancelFunc, error) {
	reqCtx := ctx
	cancel := func() {}
	if c.requestTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, c.requestTimeout)
	}
	resp, err := c.httpClient.Do(req.WithContext(reqCtx))
	if err != nil {
		cancel()
		return nil, func() {}, WrapTransportError(c.providerName, op, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
		cancel()
		return nil, func() {}, ClassifyHTTPStatus(c.providerName, op, resp.StatusCode, string(snippet))
	}
	return resp, cancel, nil
}

// DoWithRetry executes buildReq with bounded retries ONLY on retryable failures
// occurring before any response body is consumed (e.g. dial, 429, 5xx, first-byte timeout).
// Once a 2xx response is received, no further retries occur so streams are never duplicated.
func (c *Client) DoWithRetry(ctx context.Context, op string, buildReq func() (*http.Request, error)) (*http.Response, context.CancelFunc, int, error) {
	retries := 0
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, func() {}, retries, WrapTransportError(c.providerName, op, err)
		}
		req, err := buildReq()
		if err != nil {
			return nil, func() {}, retries, WrapTransportError(c.providerName, op, err)
		}
		resp, cancel, err := c.Do(ctx, op, req)
		if err == nil {
			return resp, cancel, retries, nil
		}
		if !IsRetryable(err) || attempt == c.maxRetries || ctx.Err() != nil {
			return nil, func() {}, retries, err
		}

		backoff := c.retryBaseBackoff << attempt
		if backoff > c.retryMaxBackoff {
			backoff = c.retryMaxBackoff
		}
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, func() {}, retries, WrapTransportError(c.providerName, op, ctx.Err())
		}
		retries++
	}
	return nil, func() {}, retries, WrapTransportError(c.providerName, op, ctx.Err())
}

// RecordOutcome reports a logical provider call outcome to the configured Metrics registry.
// Context cancellations (e.g. barge-in) are not counted as provider errors.
func (c *Client) RecordOutcome(retries int, err error) {
	if c.metrics == nil {
		return
	}
	recordErr := err
	if errors.Is(err, context.Canceled) || errors.Is(err, ErrCanceled) {
		recordErr = nil
	}
	c.metrics.RecordProviderCall(c.providerName, retries, recordErr)
}

// ReadBodyLimited reads up to maxBytes from r, returning ErrResponseTooLarge if more data exists.
func ReadBodyLimited(provider, op string, r io.Reader, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, WrapTransportError(provider, op, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, &ProviderError{
			Provider:  provider,
			Operation: op,
			Code:      "response_too_large",
			Message:   "response body exceeded max_response_bytes",
			Retryable: false,
			Err:       ErrResponseTooLarge,
		}
	}
	return data, nil
}

var (
	reBearer = regexp.MustCompile(`(?i)(bearer\s+)[a-z0-9._\-+/=]+`)
	reQueryK = regexp.MustCompile(`(?i)((?:api[_-]?key|token|secret|password|auth)=)[^&\s"']+`)
)

// SanitizeString scrubs Bearer tokens and secret query parameters from logs/errors.
func SanitizeString(s string) string {
	s = reBearer.ReplaceAllString(s, "${1}[REDACTED]")
	s = reQueryK.ReplaceAllString(s, "${1}[REDACTED]")
	return s
}

// RedactURL strips credentials and sensitive query parameters from a URL before logging.
func RedactURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return SanitizeString(rawURL)
	}
	if u.User != nil {
		u.User = url.User("[REDACTED]")
	}
	q := u.Query()
	for k := range q {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "key") || strings.Contains(lk, "token") || strings.Contains(lk, "secret") || strings.Contains(lk, "auth") {
			q.Set(k, "[REDACTED]")
		}
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// RedactHeaders returns a shallow redacted copy of HTTP headers safe for structured logging.
func RedactHeaders(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vals := range h {
		lk := strings.ToLower(k)
		if lk == "authorization" || lk == "x-api-key" || strings.Contains(lk, "secret") || strings.Contains(lk, "token") {
			out[k] = "[REDACTED]"
			continue
		}
		out[k] = strings.Join(vals, ", ")
	}
	return out
}
