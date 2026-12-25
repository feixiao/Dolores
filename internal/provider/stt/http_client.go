package stt

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/httpx"
)

// HTTPClientConfig holds segmented HTTP STT configuration.
type HTTPClientConfig struct {
	Endpoint             string
	APIKey               string
	Model                string
	Language             string
	SampleRate           int
	ConnectTimeout       time.Duration
	FirstByteTimeout     time.Duration
	RequestTimeout       time.Duration
	MaxResponseBytes     int64
	MaxUtteranceDuration time.Duration
	Metrics              *observability.Metrics
	Extra                map[string]any
}

// HTTPClient is a segmented HTTP STT client: buffers audio during an utterance,
// uploads WAV (multipart) or raw PCM on Finalize, and resets its buffer for the next turn.
type HTTPClient struct {
	cfg        HTTPClientConfig
	client     *httpx.Client
	maxSamples int

	mu     sync.Mutex
	buf    []int16
	closed bool
}

// NewHTTPClient creates a new segmented HTTP STT client backed by a pooled httpx.Client.
func NewHTTPClient(cfg HTTPClientConfig) (*HTTPClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("stt: endpoint is required")
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 16000
	}
	if cfg.MaxUtteranceDuration <= 0 {
		cfg.MaxUtteranceDuration = 60 * time.Second
	}
	maxSamples := int(float64(cfg.SampleRate) * cfg.MaxUtteranceDuration.Seconds())
	if maxSamples <= 0 {
		maxSamples = cfg.SampleRate * 60
	}
	client := httpx.NewClient(httpx.ClientConfig{
		ProviderName:     "stt",
		ConnectTimeout:   cfg.ConnectTimeout,
		FirstByteTimeout: cfg.FirstByteTimeout,
		RequestTimeout:   cfg.RequestTimeout,
		MaxResponseBytes: cfg.MaxResponseBytes,
		Metrics:          cfg.Metrics,
	})
	return &HTTPClient{
		cfg:        cfg,
		client:     client,
		maxSamples: maxSamples,
	}, nil
}

// Write buffers an audio frame for the segmented upload, truncating at MaxUtteranceDuration.
func (c *HTTPClient) Write(_ context.Context, pcm []int16) error {
	if len(pcm) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("stt: client closed")
	}
	if len(c.buf) >= c.maxSamples {
		return ErrMaxUtteranceReached
	}
	truncated := false
	if rem := c.maxSamples - len(c.buf); len(pcm) > rem {
		pcm = pcm[:rem]
		truncated = true
	}
	c.buf = append(c.buf, pcm...)
	if truncated {
		return ErrMaxUtteranceReached
	}
	return nil
}

// Finalize uploads the buffered audio, resets the buffer, and returns the final transcript.
func (c *HTTPClient) Finalize(ctx context.Context) (_ string, retErr error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("stt: client closed")
	}
	if len(c.buf) == 0 {
		c.mu.Unlock()
		return "", nil
	}
	samples := make([]int16, len(c.buf))
	copy(samples, c.buf)
	c.buf = c.buf[:0]
	c.mu.Unlock()

	pcmBytes := audio.Int16LEToBytes(samples, nil)

	var (
		reqBody     bytes.Buffer
		contentType string
	)
	if c.useRawPCM() {
		reqBody.Write(pcmBytes)
		contentType = "audio/pcm"
	} else {
		w := multipart.NewWriter(&reqBody)
		if c.cfg.Model != "" {
			if err := w.WriteField("model", c.cfg.Model); err != nil {
				return "", fmt.Errorf("stt: write model field: %w", err)
			}
		}
		if c.cfg.Language != "" {
			if err := w.WriteField("language", c.cfg.Language); err != nil {
				return "", fmt.Errorf("stt: write language field: %w", err)
			}
		}
		part, err := w.CreateFormFile("file", "audio.wav")
		if err != nil {
			return "", fmt.Errorf("stt: create form file: %w", err)
		}
		if _, err := part.Write(encodeWAV(c.cfg.SampleRate, 1, pcmBytes)); err != nil {
			return "", fmt.Errorf("stt: write audio: %w", err)
		}
		if err := w.Close(); err != nil {
			return "", fmt.Errorf("stt: close writer: %w", err)
		}
		contentType = w.FormDataContentType()
	}

	rawBody := reqBody.Bytes()
	retries := 0
	defer func() { c.client.RecordOutcome(retries, retErr) }()

	resp, cancel, retries, err := c.client.DoWithRetry(ctx, "finalize", func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(rawBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", contentType)
		if c.cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
		}
		return req, nil
	})
	if err != nil {
		return "", err
	}
	defer func() {
		resp.Body.Close()
		cancel()
	}()

	body, err := httpx.ReadBodyLimited("stt", "finalize", resp.Body, c.client.MaxResponseBytes())
	if err != nil {
		return "", err
	}

	var out struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", &httpx.ProviderError{
			Provider:  "stt",
			Operation: "finalize",
			Code:      "invalid_json",
			Message:   "failed to decode STT response JSON",
			Retryable: false,
			Err:       httpx.ErrInvalidResponse,
		}
	}
	return strings.TrimSpace(out.Text), nil
}

// Close releases provider resources.
func (c *HTTPClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.buf = nil
	return nil
}

func (c *HTTPClient) useRawPCM() bool {
	if c.cfg.Extra == nil {
		return false
	}
	v, ok := c.cfg.Extra["upload_format"]
	return ok && strings.EqualFold(fmt.Sprint(v), "raw_pcm")
}

// encodeWAV builds a standard 44-byte RIFF/WAVE PCM16 header followed by pcm bytes.
func encodeWAV(sampleRate int, channels int, pcm []byte) []byte {
	dataSize := uint32(len(pcm))
	const bitsPerSample = 16
	blockAlign := uint16(channels * (bitsPerSample / 8))
	byteRate := uint32(sampleRate) * uint32(blockAlign)

	out := make([]byte, 44+len(pcm))
	copy(out[0:4], "RIFF")
	binary.LittleEndian.PutUint32(out[4:8], 36+dataSize)
	copy(out[8:12], "WAVE")
	copy(out[12:16], "fmt ")
	binary.LittleEndian.PutUint32(out[16:20], 16) // PCM fmt chunk size
	binary.LittleEndian.PutUint16(out[20:22], 1)  // AudioFormat = 1 (PCM)
	binary.LittleEndian.PutUint16(out[22:24], uint16(channels))
	binary.LittleEndian.PutUint32(out[24:28], uint32(sampleRate))
	binary.LittleEndian.PutUint32(out[28:32], byteRate)
	binary.LittleEndian.PutUint16(out[32:34], blockAlign)
	binary.LittleEndian.PutUint16(out[34:36], bitsPerSample)
	copy(out[36:40], "data")
	binary.LittleEndian.PutUint32(out[40:44], dataSize)
	copy(out[44:], pcm)
	return out
}
