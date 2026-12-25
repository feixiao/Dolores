package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/provider/httpx"
)

func TestSSEClientStreamingUsageAndCancel(t *testing.T) {
	var serverCancels atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer llm-secret" {
			http.Error(w, "bad key", http.StatusUnauthorized)
			return
		}
		var reqBody map[string]any
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		tokens := []string{"今天", "北京", "天气晴朗，", "气温大约十八度。"}
		for _, tok := range tokens {
			select {
			case <-r.Context().Done():
				serverCancels.Add(1)
				return
			case <-time.After(15 * time.Millisecond):
			}
			line, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{
					{"delta": map[string]any{"content": tok}},
				},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", line)
			if flusher != nil {
				flusher.Flush()
			}
		}
		usageLine, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{
				{"delta": map[string]any{}, "finish_reason": "stop"},
			},
			"usage": map[string]any{
				"prompt_tokens":     12,
				"completion_tokens": 18,
				"total_tokens":      30,
			},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", usageLine)
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer srv.Close()

	client, err := New(Config{
		Provider:         "openai",
		Endpoint:         srv.URL,
		APIKey:           "llm-secret",
		Model:            "qwen2.5-14b",
		ConnectTimeout:   time.Second,
		FirstByteTimeout: time.Second,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("llm.New: %v", err)
	}

	var deltas []string
	var sawFinal bool
	resp, err := client.Chat(context.Background(), &ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "北京天气怎么样"}},
	}, func(delta string, final bool) error {
		if final {
			sawFinal = true
			return nil
		}
		deltas = append(deltas, delta)
		return nil
	})
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if !sawFinal {
		t.Fatal("expected final=true callback")
	}
	wantText := "今天北京天气晴朗，气温大约十八度。"
	if resp.Content != wantText || strings.Join(deltas, "") != wantText {
		t.Fatalf("content=%q deltas=%v want=%q", resp.Content, deltas, wantText)
	}
	if resp.Usage.PromptTokens != 12 || resp.Usage.CompletionTokens != 18 || resp.Usage.TotalTokens != 30 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
	if resp.FinishReason != "stop" {
		t.Fatalf("finish_reason=%q, want stop", resp.FinishReason)
	}

	// Mid-stream cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gotTokens := 0
	_, err = client.Chat(ctx, &ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "cancel me"}},
	}, func(delta string, final bool) error {
		if !final {
			gotTokens++
			if gotTokens == 2 {
				cancel()
			}
		}
		return nil
	})
	if !errors.Is(err, httpx.ErrCanceled) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation error, got %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if serverCancels.Load() < 1 {
		t.Fatalf("expected server to observe client cancellation")
	}
}

func TestSSEClientTimeoutAndAuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth" {
			http.Error(w, "invalid api key", http.StatusUnauthorized)
			return
		}
		select {
		case <-time.After(300 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	// Auth failure -> non-retryable ErrAuth
	authClient, err := New(Config{
		Provider: "openai",
		Endpoint: srv.URL + "/auth",
	})
	if err != nil {
		t.Fatalf("llm.New: %v", err)
	}
	_, err = authClient.Chat(context.Background(), &ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	}, nil)
	if !errors.Is(err, httpx.ErrAuth) || httpx.IsRetryable(err) {
		t.Fatalf("expected non-retryable ErrAuth, got %v", err)
	}

	// First-byte timeout -> retryable ErrTimeout
	slowClient, err := New(Config{
		Provider:         "openai",
		Endpoint:         srv.URL + "/slow",
		FirstByteTimeout: 50 * time.Millisecond,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("llm.New: %v", err)
	}
	_, err = slowClient.Chat(context.Background(), &ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	}, nil)
	if !errors.Is(err, httpx.ErrTimeout) || !httpx.IsRetryable(err) {
		t.Fatalf("expected retryable ErrTimeout, got %v", err)
	}
}
