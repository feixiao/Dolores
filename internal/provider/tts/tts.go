// Package tts defines the TTS provider interface, registry, and adapters.
package tts

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/httpx"
)

// SynthesizeOptions holds options for text-to-speech synthesis.
type SynthesizeOptions struct {
	Text       string         // text to synthesize
	Voice      string         // voice identifier override (optional)
	Model      string         // model identifier override (optional)
	SampleRate int            // output sample rate override (optional)
	Format     string         // output format override (e.g. "pcm", "wav")
	Extra      map[string]any // per-request provider options
}

// AudioMeta describes the PCM audio format emitted by SynthesizeStream.
type AudioMeta struct {
	SampleRate int
	Channels   int
	Format     string
}

// SynthesizeResult holds the buffered synthesized PCM audio output.
type SynthesizeResult struct {
	SampleRate int
	Channels   int
	Format     string
	Data       []byte // raw int16 LE PCM bytes
}

// ChunkFunc receives incremental raw int16 LE PCM audio chunks along with their audio metadata.
type ChunkFunc func(pcmChunk []byte, meta AudioMeta) error

// Client is a TTS client supporting both buffered and streaming chunked synthesis.
type Client interface {
	// Synthesize converts text to PCM audio and returns the full buffer.
	Synthesize(ctx context.Context, opts *SynthesizeOptions) (*SynthesizeResult, error)
	// SynthesizeStream streams synthesized PCM chunks incrementally via onChunk.
	SynthesizeStream(ctx context.Context, opts *SynthesizeOptions, onChunk ChunkFunc) (AudioMeta, error)
}

// Config holds TTS provider configuration.
type Config struct {
	Provider         string         // registry key, e.g. "custom-chunked", "kokoro", "openai-compatible"
	Endpoint         string         // e.g. http://localhost:5000/v1/audio/speech
	APIKey           string         // bearer token (optional)
	Model            string         // model identifier (optional)
	Voice            string         // voice identifier (optional)
	SampleRate       int            // output sample rate (default 24000)
	Format           string         // output format (default "pcm")
	Extra            map[string]any // provider-specific options
	ConnectTimeout   time.Duration
	FirstByteTimeout time.Duration
	RequestTimeout   time.Duration
	MaxResponseBytes int64
	Metrics          *observability.Metrics
}

// Factory constructs a TTS Client from Config.
type Factory func(cfg Config) (Client, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register registers a named TTS provider factory.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[strings.ToLower(strings.TrimSpace(name))] = f
}

func init() {
	httpFactory := func(cfg Config) (Client, error) {
		return NewHTTPClient(cfg)
	}
	for _, name := range []string{"", "custom-chunked", "http-chunked", "kokoro", "openai-compatible"} {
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
		return nil, fmt.Errorf("tts: unknown provider %q", cfg.Provider)
	}
	return factory(cfg)
}

// HTTPClient is an HTTP chunked TTS client streaming raw PCM (or WAV with auto-header strip).
type HTTPClient struct {
	cfg    Config
	client *httpx.Client
}

// NewHTTPClient creates a pooled HTTPClient.
func NewHTTPClient(cfg Config) (*HTTPClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("tts: endpoint is required")
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 24000
	}
	if cfg.Format == "" {
		cfg.Format = "pcm"
	}
	client := httpx.NewClient(httpx.ClientConfig{
		ProviderName:     "tts",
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

// Synthesize converts text to PCM audio and returns the complete buffer.
func (c *HTTPClient) Synthesize(ctx context.Context, opts *SynthesizeOptions) (*SynthesizeResult, error) {
	var buf bytes.Buffer
	meta, err := c.SynthesizeStream(ctx, opts, func(chunk []byte, _ AudioMeta) error {
		buf.Write(chunk)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &SynthesizeResult{
		SampleRate: meta.SampleRate,
		Channels:   meta.Channels,
		Format:     meta.Format,
		Data:       buf.Bytes(),
	}, nil
}

// SynthesizeStream streams synthesized PCM chunks incrementally over HTTP chunked encoding.
func (c *HTTPClient) SynthesizeStream(ctx context.Context, opts *SynthesizeOptions, onChunk ChunkFunc) (_ AudioMeta, retErr error) {
	if opts == nil {
		return AudioMeta{}, errors.New("tts: options is nil")
	}
	if strings.TrimSpace(opts.Text) == "" {
		return AudioMeta{}, errors.New("tts: text is required")
	}

	model := opts.Model
	if model == "" {
		model = c.cfg.Model
	}
	voice := opts.Voice
	if voice == "" {
		voice = c.cfg.Voice
	}
	sampleRate := opts.SampleRate
	if sampleRate <= 0 {
		sampleRate = c.cfg.SampleRate
	}
	format := opts.Format
	if format == "" {
		format = c.cfg.Format
	}

	body := make(map[string]any, 8+len(c.cfg.Extra)+len(opts.Extra))
	for k, v := range c.cfg.Extra {
		body[k] = v
	}
	for k, v := range opts.Extra {
		body[k] = v
	}
	// Provide both standard OpenAI/Kokoro ("input", "response_format") and custom ("text", "format")
	// fields unless provider is strictly OpenAI-compatible.
	body["input"] = opts.Text
	body["response_format"] = format
	if !strings.EqualFold(c.cfg.Provider, "openai-compatible") && !strings.EqualFold(c.cfg.Provider, "kokoro") {
		body["text"] = opts.Text
		body["format"] = format
	}
	if model != "" {
		body["model"] = model
	}
	if voice != "" {
		body["voice"] = voice
	}
	if sampleRate > 0 {
		body["sample_rate"] = sampleRate
	}

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return AudioMeta{}, fmt.Errorf("tts: marshal request: %w", err)
	}

	retries := 0
	defer func() { c.client.RecordOutcome(retries, retErr) }()

	// Retry only before the audio stream opens so chunks are never duplicated.
	resp, cancel, retries, err := c.client.DoWithRetry(ctx, "synthesize", func() (*http.Request, error) {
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
		return AudioMeta{}, err
	}
	defer func() {
		resp.Body.Close()
		cancel()
	}()

	meta := AudioMeta{
		SampleRate: sampleRate,
		Channels:   1,
		Format:     "pcm",
	}

	maxBytes := c.client.MaxResponseBytes()
	var (
		totalRead int64
		buf       = make([]byte, 4096)
		hdrBuf    []byte
		hdrParsed bool
		expectWAV = strings.EqualFold(format, "wav") || strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "wav")
		carry     byte
		hasCarry  bool
	)

	emitAligned := func(data []byte) error {
		if len(data) == 0 || onChunk == nil {
			return nil
		}
		var aligned []byte
		if hasCarry {
			aligned = make([]byte, 1+len(data))
			aligned[0] = carry
			copy(aligned[1:], data)
			hasCarry = false
		} else {
			aligned = data
		}
		if len(aligned)%2 == 1 {
			carry = aligned[len(aligned)-1]
			hasCarry = true
			aligned = aligned[:len(aligned)-1]
		}
		if len(aligned) == 0 {
			return nil
		}
		return onChunk(aligned, meta)
	}

	for {
		if err := ctx.Err(); err != nil {
			return meta, httpx.WrapTransportError("tts", "synthesize", err)
		}
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			totalRead += int64(n)
			if maxBytes > 0 && totalRead > maxBytes {
				return meta, &httpx.ProviderError{
					Provider:  "tts",
					Operation: "synthesize",
					Code:      "response_too_large",
					Message:   "TTS stream exceeded max_response_bytes",
					Retryable: false,
					Err:       httpx.ErrResponseTooLarge,
				}
			}

			chunk := buf[:n]
			if !hdrParsed {
				hdrBuf = append(hdrBuf, chunk...)
				if len(hdrBuf) >= 4 && string(hdrBuf[:4]) == "RIFF" {
					expectWAV = true
				}
				if expectWAV {
					if len(hdrBuf) < 44 {
						if readErr == nil {
							continue
						}
					} else {
						if sr, ch, dataOff, ok := parseWAVHeader(hdrBuf); ok {
							if sr > 0 {
								meta.SampleRate = sr
							}
							if ch > 0 {
								meta.Channels = ch
							}
							hdrParsed = true
							if dataOff < len(hdrBuf) {
								if err := emitAligned(hdrBuf[dataOff:]); err != nil {
									return meta, err
								}
							}
							hdrBuf = nil
						} else if readErr == nil {
							continue
						}
					}
				} else if len(hdrBuf) >= 4 || readErr != nil {
					hdrParsed = true
					if err := emitAligned(hdrBuf); err != nil {
						return meta, err
					}
					hdrBuf = nil
				}
			} else {
				if err := emitAligned(chunk); err != nil {
					return meta, err
				}
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if !hdrParsed && len(hdrBuf) > 0 {
					if err := emitAligned(hdrBuf); err != nil {
						return meta, err
					}
				}
				return meta, nil
			}
			return meta, httpx.WrapTransportError("tts", "synthesize", readErr)
		}
	}
}

func parseWAVHeader(b []byte) (sampleRate int, channels int, dataOffset int, ok bool) {
	if len(b) < 44 || string(b[0:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return 0, 0, 0, false
	}
	pos := 12
	for pos+8 <= len(b) {
		id := string(b[pos : pos+4])
		size := int(binary.LittleEndian.Uint32(b[pos+4 : pos+8]))
		pos += 8
		if id == "fmt " {
			if pos+16 > len(b) {
				return 0, 0, 0, false
			}
			channels = int(binary.LittleEndian.Uint16(b[pos+2 : pos+4]))
			sampleRate = int(binary.LittleEndian.Uint32(b[pos+4 : pos+8]))
		} else if id == "data" {
			return sampleRate, channels, pos, true
		}
		pos += size
		if size%2 == 1 {
			pos++
		}
	}
	return 0, 0, 0, false
}
