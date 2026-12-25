// Package embedding defines the Embedding provider interface, registry, and HTTP adapter.
package embedding

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/httpx"
)

// Client computes dense vector embeddings for input strings.
type Client interface {
	Embed(ctx context.Context, inputs []string) ([][]float32, error)
}

// Config holds embedding provider configuration.
type Config struct {
	Provider         string         // registry key, e.g. "openai", "openai-compatible", "lm-studio"
	Endpoint         string         // e.g. http://localhost:1234/v1/embeddings
	APIKey           string         // bearer token (optional)
	Model            string         // model identifier (e.g. "bge-m3")
	Extra            map[string]any // provider-specific options
	ConnectTimeout   time.Duration
	FirstByteTimeout time.Duration
	RequestTimeout   time.Duration
	MaxResponseBytes int64
	Metrics          *observability.Metrics
}

// Factory constructs an embedding Client from Config.
type Factory func(cfg Config) (Client, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register registers a named embedding provider factory.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[strings.ToLower(strings.TrimSpace(name))] = f
}

func init() {
	httpFactory := func(cfg Config) (Client, error) {
		return NewHTTPClient(cfg)
	}
	for _, name := range []string{"", "openai", "openai-compatible", "lm-studio", "http"} {
		Register(name, httpFactory)
	}
}

// New creates a Client from the registered provider named by cfg.Provider.
func New(cfg Config) (Client, error) {
	key := strings.ToLower(strings.TrimSpace(cfg.Provider))
	registryMu.RLock()
	factory, ok := registry[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("embedding: unknown provider %q", cfg.Provider)
	}
	return factory(cfg)
}

// HTTPClient calls a standard /v1/embeddings JSON endpoint (LM Studio, OpenAI, vLLM, etc.).
type HTTPClient struct {
	cfg    Config
	client *httpx.Client
}

// NewHTTPClient creates a pooled HTTPClient for embeddings.
func NewHTTPClient(cfg Config) (*HTTPClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("embedding: endpoint is required")
	}
	client := httpx.NewClient(httpx.ClientConfig{
		ProviderName:     "embedding",
		ConnectTimeout:   cfg.ConnectTimeout,
		FirstByteTimeout: cfg.FirstByteTimeout,
		RequestTimeout:   cfg.RequestTimeout,
		MaxResponseBytes: cfg.MaxResponseBytes,
		Metrics:          cfg.Metrics,
	})
	return &HTTPClient{
		cfg:    cfg,
		client: client,
	}, nil
}

// Embed returns one embedding vector per input string in the same order as inputs.
func (c *HTTPClient) Embed(ctx context.Context, inputs []string) (_ [][]float32, retErr error) {
	if len(inputs) == 0 {
		return nil, nil
	}

	body := make(map[string]any, 3+len(c.cfg.Extra))
	for k, v := range c.cfg.Extra {
		body[k] = v
	}
	if c.cfg.Model != "" {
		body["model"] = c.cfg.Model
	}
	body["input"] = inputs

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("embedding: marshal request: %w", err)
	}

	retries := 0
	defer func() { c.client.RecordOutcome(retries, retErr) }()

	resp, cancel, retries, err := c.client.DoWithRetry(ctx, "embed", func() (*http.Request, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(jsonBody))
		if err != nil {
			return nil, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if c.cfg.APIKey != "" {
			httpReq.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
		}
		return httpReq, nil
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		resp.Body.Close()
		cancel()
	}()

	raw, err := httpx.ReadBodyLimited("embedding", "embed", resp.Body, c.client.MaxResponseBytes())
	if err != nil {
		return nil, err
	}

	var parsed struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, &httpx.ProviderError{
			Provider:  "embedding",
			Operation: "embed",
			Code:      "invalid_json",
			Message:   "failed to decode embedding response JSON",
			Retryable: false,
			Err:       httpx.ErrInvalidResponse,
		}
	}
	if len(parsed.Data) != len(inputs) {
		return nil, &httpx.ProviderError{
			Provider:  "embedding",
			Operation: "embed",
			Code:      "count_mismatch",
			Message:   fmt.Sprintf("embedding count %d != input count %d", len(parsed.Data), len(inputs)),
			Retryable: false,
			Err:       httpx.ErrInvalidResponse,
		}
	}

	out := make([][]float32, len(inputs))
	for i, item := range parsed.Data {
		idx := item.Index
		if idx < 0 || idx >= len(inputs) {
			idx = i
		}
		out[idx] = item.Embedding
	}
	return out, nil
}
