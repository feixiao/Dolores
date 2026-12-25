package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestClassifyHTTPStatusAndSanitization(t *testing.T) {
	cases := []struct {
		status    int
		wantErr   error
		retryable bool
	}{
		{http.StatusUnauthorized, ErrAuth, false},
		{http.StatusForbidden, ErrAuth, false},
		{http.StatusTooManyRequests, ErrRateLimited, true},
		{http.StatusGatewayTimeout, ErrTimeout, true},
		{http.StatusInternalServerError, ErrProviderUnavailable, true},
		{http.StatusBadRequest, ErrInvalidResponse, false},
	}
	for _, tc := range cases {
		err := ClassifyHTTPStatus("llm", "chat", tc.status, "failed with Bearer sk-secret-123 and api_key=abc123")
		if !errors.Is(err, tc.wantErr) {
			t.Errorf("status %d: got %v, want %v", tc.status, err, tc.wantErr)
		}
		if IsRetryable(err) != tc.retryable {
			t.Errorf("status %d: retryable=%v, want %v", tc.status, IsRetryable(err), tc.retryable)
		}
		if strings.Contains(err.Error(), "sk-secret-123") || strings.Contains(err.Error(), "abc123") {
			t.Errorf("status %d: secret leaked in error: %s", tc.status, err.Error())
		}
	}

	redacted := RedactURL("https://user:pass@example.com/v1?api_key=xyz&model=test&token=secret")
	if strings.Contains(redacted, "pass") || strings.Contains(redacted, "xyz") || strings.Contains(redacted, "secret") {
		t.Fatalf("secret leaked in RedactURL: %s", redacted)
	}
	if !strings.Contains(redacted, "model=test") {
		t.Fatalf("non-secret query param lost: %s", redacted)
	}

	h := http.Header{}
	h.Set("Authorization", "Bearer topsecret")
	h.Set("Content-Type", "application/json")
	rh := RedactHeaders(h)
	if rh["Authorization"] != "[REDACTED]" || rh["Content-Type"] != "application/json" {
		t.Fatalf("unexpected RedactHeaders: %+v", rh)
	}
}

func TestReadSSEArbitraryLengthAndLimits(t *testing.T) {
	bigPayload := strings.Repeat("a", 80*1024) // > 64KB bufio.Scanner limit
	stream := ": keepalive\n\nevent: message\ndata: " + bigPayload + "\n\ndata: [DONE]\n\n"

	var events []SSEEvent
	err := ReadSSE(context.Background(), "llm", "chat", strings.NewReader(stream), 256*1024, func(ev SSEEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadSSE: %v", err)
	}
	if len(events) != 2 || events[0].Event != "message" || len(events[0].Data) != len(bigPayload) || events[1].Data != "[DONE]" {
		t.Fatalf("unexpected SSE events: count=%d", len(events))
	}

	// Exceeding maxBytes returns ErrResponseTooLarge
	err = ReadSSE(context.Background(), "llm", "chat", strings.NewReader(stream), 1024, func(SSEEvent) error {
		return nil
	})
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
}

func TestClientFirstByteTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(300 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	c := NewClient(ClientConfig{
		ProviderName:     "test",
		ConnectTimeout:   time.Second,
		FirstByteTimeout: 50 * time.Millisecond,
		RequestTimeout:   time.Second,
	})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	_, cancel, err := c.Do(context.Background(), "get", req)
	defer cancel()
	if !errors.Is(err, ErrTimeout) || !IsRetryable(err) {
		t.Fatalf("expected retryable ErrTimeout, got %v", err)
	}
}
