// Package stt defines the STT provider interface, registry, and adapters.
package stt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/httpx"
)

// ErrMaxUtteranceReached signals that an utterance reached MaxUtteranceDuration and
// should be finalized by the caller.
var ErrMaxUtteranceReached = errors.New("stt: max utterance duration reached")

// PartialFunc receives partial or final transcription text during streaming.
type PartialFunc func(text string, final bool)

// Transcriber streams audio frames to an STT provider and produces a final transcript.
type Transcriber interface {
	// Write appends a mono int16 PCM audio frame (default 16kHz) to the current utterance.
	Write(ctx context.Context, pcm []int16) error
	// Finalize signals end-of-utterance, returns the final transcript, and resets utterance state.
	Finalize(ctx context.Context) (string, error)
	// Close releases provider resources.
	Close() error
}

// Config holds provider-agnostic STT configuration.
type Config struct {
	Provider             string         // registry key, e.g. "sherpa-onnx-ws" or "segmented-http"
	Endpoint             string         // ws://, wss://, http://, or https:// URL
	APIKey               string         // bearer token (optional)
	Model                string         // model identifier (optional)
	Language             string         // expected language hint (optional, e.g. "zh" or "en")
	SampleRate           int            // input sample rate (default 16000)
	ConnectTimeout       time.Duration  // connection/handshake timeout (default 3s)
	FirstByteTimeout     time.Duration  // response header timeout (default 5s)
	RequestTimeout       time.Duration  // per-utterance finalize timeout (default 30s)
	MaxResponseBytes     int64          // max response size (default 16 MiB)
	MaxUtteranceDuration time.Duration          // max audio per utterance (default 60s)
	OnPartial            PartialFunc            // optional streaming partial callback
	Metrics              *observability.Metrics // optional runtime metrics
	Extra                map[string]any         // provider-specific options
}

// Factory constructs a Transcriber from Config.
type Factory func(cfg Config) (Transcriber, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register registers a named STT provider factory.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[strings.ToLower(strings.TrimSpace(name))] = f
}

func init() {
	wsFactory := func(cfg Config) (Transcriber, error) {
		return NewWSClient(WSClientConfig{
			Endpoint:             cfg.Endpoint,
			APIKey:               cfg.APIKey,
			Model:                cfg.Model,
			Language:             cfg.Language,
			SampleRate:           cfg.SampleRate,
			DialTimeout:          cfg.ConnectTimeout,
			ReadTimeout:          cfg.RequestTimeout,
			WriteTimeout:         cfg.ConnectTimeout,
			MaxResponseBytes:     cfg.MaxResponseBytes,
			MaxUtteranceDuration: cfg.MaxUtteranceDuration,
			OnPartial:            cfg.OnPartial,
			Metrics:              cfg.Metrics,
			Extra:                cfg.Extra,
		})
	}
	httpFactory := func(cfg Config) (Transcriber, error) {
		return NewHTTPClient(HTTPClientConfig{
			Endpoint:             cfg.Endpoint,
			APIKey:               cfg.APIKey,
			Model:                cfg.Model,
			Language:             cfg.Language,
			SampleRate:           cfg.SampleRate,
			ConnectTimeout:       cfg.ConnectTimeout,
			FirstByteTimeout:     cfg.FirstByteTimeout,
			RequestTimeout:       cfg.RequestTimeout,
			MaxResponseBytes:     cfg.MaxResponseBytes,
			MaxUtteranceDuration: cfg.MaxUtteranceDuration,
			Metrics:              cfg.Metrics,
			Extra:                cfg.Extra,
		})
	}
	Register("sherpa-onnx-ws", wsFactory)
	Register("websocket", wsFactory)
	Register("segmented-http", httpFactory)
	Register("http", httpFactory)
}

// New creates a Transcriber from the registered provider named by cfg.Provider.
func New(cfg Config) (Transcriber, error) {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.MaxUtteranceDuration <= 0 {
		cfg.MaxUtteranceDuration = 60 * time.Second
	}
	key := strings.ToLower(strings.TrimSpace(cfg.Provider))
	registryMu.RLock()
	factory, ok := registry[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("stt: unknown provider %q", cfg.Provider)
	}
	return factory(cfg)
}

// WSClientConfig holds WebSocket streaming STT configuration.
type WSClientConfig struct {
	Endpoint             string
	APIKey               string
	Model                string
	Language             string
	SampleRate           int
	DialTimeout          time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	MaxResponseBytes     int64
	MaxUtteranceDuration time.Duration
	OnPartial            PartialFunc
	Metrics              *observability.Metrics
	Extra                map[string]any
}

type wsResult struct {
	text string
	err  error
}

// WSClient is a WebSocket streaming STT client supporting sherpa-onnx float32 LE
// streaming audio frames (or int16 LE when Extra["audio_encoding"]=="int16") with
// real-time partial callbacks and context-aware Finalize.
type WSClient struct {
	cfg        WSClientConfig
	maxSamples int

	mu          sync.Mutex
	conn        *websocket.Conn
	writeBuf    []byte
	samplesSent int
	lastPartial string
	finalCh     chan wsResult
	readDone    chan struct{}
	closed      bool
}

// NewWSClient creates a new WebSocket streaming STT client.
func NewWSClient(cfg WSClientConfig) (*WSClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("stt: endpoint is required")
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 3 * time.Second
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = 16 << 20
	}
	if cfg.MaxUtteranceDuration <= 0 {
		cfg.MaxUtteranceDuration = 60 * time.Second
	}
	maxSamples := int(float64(cfg.SampleRate) * cfg.MaxUtteranceDuration.Seconds())
	if maxSamples <= 0 {
		maxSamples = cfg.SampleRate * 60
	}
	return &WSClient{
		cfg:        cfg,
		maxSamples: maxSamples,
	}, nil
}

// Write appends an audio frame to the current utterance, dialing lazily on first frame.
func (c *WSClient) Write(ctx context.Context, pcm []int16) error {
	if len(pcm) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return httpx.WrapTransportError("stt", "write", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("stt: client closed")
	}

	if c.samplesSent >= c.maxSamples {
		return ErrMaxUtteranceReached
	}
	truncated := false
	if remaining := c.maxSamples - c.samplesSent; len(pcm) > remaining {
		pcm = pcm[:remaining]
		truncated = true
	}

	if c.conn == nil {
		if err := c.dialLocked(ctx); err != nil {
			return err
		}
	}

	if c.useInt16Encoding() {
		c.writeBuf = audio.Int16LEToBytes(pcm, c.writeBuf)
	} else {
		c.writeBuf = audio.Int16ToFloat32LE(pcm, c.writeBuf)
	}

	deadline := time.Now().Add(c.cfg.WriteTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = c.conn.SetWriteDeadline(deadline)
	if err := c.conn.WriteMessage(websocket.BinaryMessage, c.writeBuf); err != nil {
		c.resetConnLocked()
		return httpx.WrapTransportError("stt", "write", err)
	}
	c.samplesSent += len(pcm)
	if truncated {
		return ErrMaxUtteranceReached
	}
	return nil
}

// Finalize signals end-of-utterance, waits for the final transcript (honoring ctx and
// ReadTimeout), and resets the utterance state for the next turn.
func (c *WSClient) Finalize(ctx context.Context) (_ string, retErr error) {
	recorded := false
	record := func(err error) {
		if recorded || c.cfg.Metrics == nil {
			return
		}
		recorded = true
		if errors.Is(err, context.Canceled) || errors.Is(err, httpx.ErrCanceled) {
			err = nil
		}
		c.cfg.Metrics.RecordProviderCall("stt", 0, err)
	}
	defer func() { record(retErr) }()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("stt: client closed")
	}
	conn := c.conn
	finalCh := c.finalCh
	if conn == nil {
		c.samplesSent = 0
		c.lastPartial = ""
		c.mu.Unlock()
		recorded = true // nothing sent to STT
		return "", nil
	}

	writeDeadline := time.Now().Add(c.cfg.WriteTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(writeDeadline) {
		writeDeadline = dl
	}
	_ = conn.SetWriteDeadline(writeDeadline)

	var writeErr error
	if c.useDoneTextFinalize() {
		writeErr = conn.WriteMessage(websocket.TextMessage, []byte("Done"))
	} else {
		writeErr = conn.WriteJSON(map[string]any{"type": "finalize"})
	}
	if writeErr != nil {
		c.resetConnLocked()
		c.mu.Unlock()
		return "", httpx.WrapTransportError("stt", "finalize", writeErr)
	}
	c.mu.Unlock()

	waitCtx := ctx
	cancel := func() {}
	if c.cfg.ReadTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, c.cfg.ReadTimeout)
	}
	defer cancel()

	var res wsResult
	select {
	case res = <-finalCh:
	case <-waitCtx.Done():
		c.mu.Lock()
		c.resetConnLocked()
		c.mu.Unlock()
		return "", httpx.WrapTransportError("stt", "finalize", waitCtx.Err())
	}

	c.mu.Lock()
	lastPartial := c.lastPartial
	c.resetConnLocked()
	c.mu.Unlock()

	if res.err != nil {
		return "", res.err
	}
	text := strings.TrimSpace(res.text)
	if text == "" {
		text = strings.TrimSpace(lastPartial)
	}
	if text != "" && c.cfg.OnPartial != nil {
		c.cfg.OnPartial(text, true)
	}
	return text, nil
}

// Close releases provider resources.
func (c *WSClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	c.resetConnLocked()
	return nil
}

func (c *WSClient) dialLocked(ctx context.Context) error {
	headers := make(http.Header)
	if c.cfg.APIKey != "" {
		headers.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	conn, err := httpx.DialWS(ctx, "stt", "dial", c.cfg.Endpoint, headers, c.cfg.DialTimeout)
	if err != nil {
		return err
	}
	if c.cfg.MaxResponseBytes > 0 {
		conn.SetReadLimit(c.cfg.MaxResponseBytes)
	}
	c.conn = conn
	c.samplesSent = 0
	c.lastPartial = ""
	c.finalCh = make(chan wsResult, 1)
	c.readDone = make(chan struct{})
	go c.readLoop(conn, c.finalCh, c.readDone)
	return nil
}

func (c *WSClient) readLoop(conn *websocket.Conn, finalCh chan wsResult, done chan struct{}) {
	defer close(done)
	var lastPartial string
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) && (ce.Code == websocket.CloseNormalClosure || ce.Code == websocket.CloseGoingAway) {
				finalCh <- wsResult{text: lastPartial}
				return
			}
			finalCh <- wsResult{err: httpx.WrapTransportError("stt", "read", err)}
			return
		}
		var msg struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			IsFinal bool   `json:"is_final"`
			Segment int    `json:"segment"`
		}
		if json.Unmarshal(data, &msg) != nil {
			continue
		}
		text := strings.TrimSpace(msg.Text)
		if msg.Type == "final" || msg.IsFinal {
			finalCh <- wsResult{text: text}
			return
		}
		if text != "" && text != lastPartial {
			lastPartial = text
			c.mu.Lock()
			c.lastPartial = text
			c.mu.Unlock()
			if c.cfg.OnPartial != nil {
				c.cfg.OnPartial(text, false)
			}
		}
	}
}

func (c *WSClient) resetConnLocked() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
	c.samplesSent = 0
	c.lastPartial = ""
}

func (c *WSClient) useInt16Encoding() bool {
	if c.cfg.Extra == nil {
		return false
	}
	v, ok := c.cfg.Extra["audio_encoding"]
	return ok && strings.EqualFold(fmt.Sprint(v), "int16")
}

func (c *WSClient) useDoneTextFinalize() bool {
	if c.cfg.Extra == nil {
		return false
	}
	v, ok := c.cfg.Extra["finalize_mode"]
	return ok && strings.EqualFold(fmt.Sprint(v), "done")
}
