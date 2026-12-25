// Package llm defines the LLM provider interface, registry, and adapters.
package llm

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

// StreamFunc receives incremental text deltas as the LLM streams output.
// When final is true, delta is empty and streaming has finished.
type StreamFunc func(delta string, final bool) error

// ChatMessage is a chat message with role and content.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatRequest carries messages and optional generation parameters.
type ChatRequest struct {
	Messages    []ChatMessage `json:"messages"`
	Model       string        `json:"model,omitempty"`
	Stream      bool          `json:"stream,omitempty"`
	Temperature *float64      `json:"temperature,omitempty"`
	MaxTokens   int           `json:"max_tokens,omitempty"`
}

// Usage holds token usage statistics reported by the LLM provider.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatResponse represents the aggregated completion result.
type ChatResponse struct {
	Content      string
	FinishReason string
	Usage        Usage
}

// Client is an LLM client for streaming chat completions.
type Client interface {
	// Chat sends a chat request, streams incremental deltas to fn, and returns the final response.
	Chat(ctx context.Context, req *ChatRequest, fn StreamFunc) (*ChatResponse, error)
}

// Config holds LLM provider configuration.
type Config struct {
	Provider         string         // registry key, e.g. "openai", "openai-compatible", "custom-sse"
	Endpoint         string         // e.g. http://localhost:1234/v1/chat/completions
	APIKey           string         // bearer token (optional)
	Model            string         // default model identifier (optional)
	Extra            map[string]any // provider-specific options merged into request body
	ConnectTimeout   time.Duration
	FirstByteTimeout time.Duration
	RequestTimeout   time.Duration
	MaxResponseBytes int64
	Metrics          *observability.Metrics
}

// Factory constructs an LLM Client from Config.
type Factory func(cfg Config) (Client, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register registers a named LLM provider factory.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[strings.ToLower(strings.TrimSpace(name))] = f
}

func init() {
	sseFactory := func(cfg Config) (Client, error) {
		return NewSSEClient(cfg)
	}
	for _, name := range []string{"", "openai", "openai-compatible", "sse", "custom-sse", "lm-studio"} {
		Register(name, sseFactory)
	}
}

// New creates a Client from the registered provider named by cfg.Provider.
func New(cfg Config) (Client, error) {
	key := strings.ToLower(strings.TrimSpace(cfg.Provider))
	registryMu.RLock()
	factory, ok := registry[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("llm: unknown provider %q", cfg.Provider)
	}
	return factory(cfg)
}

// SSEClient is an SSE streaming LLM client supporting standard OpenAI-compatible
// Chat Completions (LM Studio, llama-server, vLLM, etc.) as well as simple {"delta":"..."} frames.
type SSEClient struct {
	cfg    Config
	client *httpx.Client
}

// NewSSEClient creates a pooled SSEClient.
func NewSSEClient(cfg Config) (*SSEClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("llm: endpoint is required")
	}
	client := httpx.NewClient(httpx.ClientConfig{
		ProviderName:     "llm",
		ConnectTimeout:   cfg.ConnectTimeout,
		FirstByteTimeout: cfg.FirstByteTimeout,
		RequestTimeout:   cfg.RequestTimeout,
		MaxResponseBytes: cfg.MaxResponseBytes,
		Metrics:          cfg.Metrics,
	})
	return &SSEClient{
		cfg:    cfg,
		client: client,
	}, nil
}

// Chat streams a chat completion over SSE and returns the aggregated content and usage.
func (c *SSEClient) Chat(ctx context.Context, req *ChatRequest, fn StreamFunc) (_ *ChatResponse, retErr error) {
	if req == nil {
		return nil, errors.New("llm: request is nil")
	}
	if len(req.Messages) == 0 {
		return nil, errors.New("llm: messages is required")
	}

	model := req.Model
	if model == "" {
		model = c.cfg.Model
	}

	body := make(map[string]any, 6+len(c.cfg.Extra))
	for k, v := range c.cfg.Extra {
		body[k] = v
	}
	if model != "" {
		body["model"] = model
	}
	body["stream"] = true
	body["messages"] = req.Messages
	if req.Temperature != nil {
		body["temperature"] = *req.Temperature
	}
	if req.MaxTokens > 0 {
		body["max_tokens"] = req.MaxTokens
	}

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("llm: marshal request: %w", err)
	}

	retries := 0
	defer func() { c.client.RecordOutcome(retries, retErr) }()

	// Retry only before the SSE stream opens (e.g. connect failure, 429, 5xx, first-byte timeout).
	resp, cancel, retries, err := c.client.DoWithRetry(ctx, "chat", func() (*http.Request, error) {
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(jsonBody))
		if err != nil {
			return nil, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Accept", "text/event-stream")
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

	var (
		fullText     strings.Builder
		finishReason string
		usage        Usage
		stopSentinel = errors.New("sse_done")
	)

	sseErr := httpx.ReadSSE(ctx, "llm", "chat", resp.Body, c.client.MaxResponseBytes(), func(ev httpx.SSEEvent) error {
		payload := strings.TrimSpace(ev.Data)
		if payload == "" {
			return nil
		}
		if payload == "[DONE]" {
			return stopSentinel
		}

		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Delta string `json:"delta"` // fallback for custom simplified SSE mocks
			Usage *Usage `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			return nil
		}
		if chunk.Usage != nil {
			usage = *chunk.Usage
		}
		delta := ""
		if len(chunk.Choices) > 0 {
			delta = chunk.Choices[0].Delta.Content
			if chunk.Choices[0].FinishReason != nil && *chunk.Choices[0].FinishReason != "" {
				finishReason = *chunk.Choices[0].FinishReason
			}
		} else if chunk.Delta != "" {
			delta = chunk.Delta
		}
		if delta != "" {
			fullText.WriteString(delta)
			if fn != nil {
				if err := fn(delta, false); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if sseErr != nil && !errors.Is(sseErr, stopSentinel) {
		return nil, sseErr
	}

	if fn != nil {
		if err := fn("", true); err != nil {
			return nil, err
		}
	}
	if finishReason == "" {
		finishReason = "stop"
	}

	return &ChatResponse{
		Content:      fullText.String(),
		FinishReason: finishReason,
		Usage:        usage,
	}, nil
}
