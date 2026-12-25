package embedding

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/provider/httpx"
)

func TestHTTPClientEmbedOrderingAndErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/err" {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("Authorization") != "Bearer emb-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		// Return out-of-order indices to verify sorting by index
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{"index": 1, "embedding": []float32{0.0, 1.0, 0.0}},
				{"index": 0, "embedding": []float32{1.0, 0.0, 0.0}},
			},
		})
	}))
	defer srv.Close()

	c, err := New(Config{
		Provider:       "openai-compatible",
		Endpoint:       srv.URL,
		APIKey:         "emb-key",
		Model:          "bge-m3",
		ConnectTimeout: time.Second,
		RequestTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("embedding.New: %v", err)
	}

	vecs, err := c.Embed(context.Background(), []string{"first", "second"})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(vecs) != 2 || vecs[0][0] != 1.0 || vecs[1][1] != 1.0 {
		t.Fatalf("unexpected vectors: %+v", vecs)
	}

	// 503 -> retryable ErrProviderUnavailable
	errClient, _ := New(Config{Provider: "openai", Endpoint: srv.URL + "/err"})
	_, err = errClient.Embed(context.Background(), []string{"x"})
	if !errors.Is(err, httpx.ErrProviderUnavailable) || !httpx.IsRetryable(err) {
		t.Fatalf("expected retryable ErrProviderUnavailable, got %v", err)
	}
}
