package stt

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/feixiao/Dolores/internal/provider/httpx"
)

func TestWSClientStreamingPartialsFinalizeAndCancel(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer stt-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		frames := 0
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if mt == websocket.BinaryMessage {
				frames++
				if frames == 2 {
					_ = conn.WriteJSON(map[string]any{"type": "partial", "text": "今天天"})
				}
			} else if mt == websocket.TextMessage {
				if strings.Contains(string(data), "finalize") {
					_ = conn.WriteJSON(map[string]any{"type": "final", "text": "今天天气怎么样"})
					return
				}
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	var (
		mu       sync.Mutex
		partials []string
		gotFinal bool
	)
	tr, err := New(Config{
		Provider:             "sherpa-onnx-ws",
		Endpoint:             wsURL,
		APIKey:               "stt-key",
		SampleRate:           16000,
		ConnectTimeout:       2 * time.Second,
		RequestTimeout:       2 * time.Second,
		MaxUtteranceDuration: 2 * time.Second,
		OnPartial: func(text string, final bool) {
			mu.Lock()
			partials = append(partials, text)
			if final {
				gotFinal = true
			}
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("stt.New: %v", err)
	}
	defer tr.Close()

	frame := make([]int16, 320)
	for i := range frame {
		frame[i] = 1000
	}
	for range 3 {
		if err := tr.Write(context.Background(), frame); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}

	got, err := tr.Finalize(context.Background())
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if got != "今天天气怎么样" {
		t.Fatalf("Finalize text = %q, want %q", got, "今天天气怎么样")
	}

	mu.Lock()
	hasPartial := len(partials) >= 1 && partials[0] == "今天天"
	finalCalled := gotFinal
	mu.Unlock()
	if !hasPartial || !finalCalled {
		t.Fatalf("expected partial and final callbacks, partials=%v finalCalled=%v", partials, finalCalled)
	}

	// Reuse same client for a second utterance
	if err := tr.Write(context.Background(), frame); err != nil {
		t.Fatalf("Write turn 2: %v", err)
	}
	got2, err := tr.Finalize(context.Background())
	if err != nil || got2 != "今天天气怎么样" {
		t.Fatalf("Finalize turn 2 = %q err=%v", got2, err)
	}
}

func TestWSClientMaxUtteranceAndTimeout(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
			// Intentionally never respond to trigger Finalize timeout
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	tr, err := New(Config{
		Provider:             "sherpa-onnx-ws",
		Endpoint:             wsURL,
		SampleRate:           16000,
		RequestTimeout:       80 * time.Millisecond,
		MaxUtteranceDuration: 40 * time.Millisecond, // 640 samples
	})
	if err != nil {
		t.Fatalf("stt.New: %v", err)
	}
	defer tr.Close()

	if err := tr.Write(context.Background(), make([]int16, 320)); err != nil {
		t.Fatalf("Write 1: %v", err)
	}
	// Exceeds 40ms limit on second write
	if err := tr.Write(context.Background(), make([]int16, 640)); !errors.Is(err, ErrMaxUtteranceReached) {
		t.Fatalf("Write 2: got %v, want ErrMaxUtteranceReached", err)
	}

	_, err = tr.Finalize(context.Background())
	if !errors.Is(err, httpx.ErrTimeout) || !httpx.IsRetryable(err) {
		t.Fatalf("expected retryable ErrTimeout from Finalize, got %v", err)
	}
}

func TestHTTPClientSegmentedWAVUploadAndErrors(t *testing.T) {
	var (
		gotWAVBytes []byte
		gotModel    string
		gotLang     string
		callCount   int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount >= 2 {
			http.Error(w, "upstream down", http.StatusServiceUnavailable)
			return
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotModel = r.FormValue("model")
		gotLang = r.FormValue("language")
		f, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer f.Close()
		gotWAVBytes, _ = io.ReadAll(f)
		_ = json.NewEncoder(w).Encode(map[string]string{"text": "hello world"})
	}))
	defer srv.Close()

	tr, err := New(Config{
		Provider:   "segmented-http",
		Endpoint:   srv.URL,
		Model:      "whisper-large",
		Language:   "en",
		SampleRate: 16000,
	})
	if err != nil {
		t.Fatalf("stt.New: %v", err)
	}
	defer tr.Close()

	samples := make([]int16, 1600) // 100ms
	if err := tr.Write(context.Background(), samples); err != nil {
		t.Fatalf("Write: %v", err)
	}
	text, err := tr.Finalize(context.Background())
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if text != "hello world" {
		t.Fatalf("text = %q, want hello world", text)
	}
	if gotModel != "whisper-large" || gotLang != "en" {
		t.Fatalf("model=%q lang=%q", gotModel, gotLang)
	}

	// Validate 44-byte RIFF/WAVE PCM header integrity
	if len(gotWAVBytes) != 44+len(samples)*2 {
		t.Fatalf("wav len=%d, want %d", len(gotWAVBytes), 44+len(samples)*2)
	}
	if string(gotWAVBytes[0:4]) != "RIFF" || string(gotWAVBytes[8:12]) != "WAVE" || string(gotWAVBytes[36:40]) != "data" {
		t.Fatalf("invalid WAV header markers: %q %q %q", gotWAVBytes[0:4], gotWAVBytes[8:12], gotWAVBytes[36:40])
	}
	if sr := binary.LittleEndian.Uint32(gotWAVBytes[24:28]); sr != 16000 {
		t.Fatalf("wav sampleRate=%d, want 16000", sr)
	}
	if br := binary.LittleEndian.Uint32(gotWAVBytes[28:32]); br != 32000 {
		t.Fatalf("wav byteRate=%d, want 32000", br)
	}
	if ba := binary.LittleEndian.Uint16(gotWAVBytes[32:34]); ba != 2 {
		t.Fatalf("wav blockAlign=%d, want 2", ba)
	}
	if bps := binary.LittleEndian.Uint16(gotWAVBytes[34:36]); bps != 16 {
		t.Fatalf("wav bitsPerSample=%d, want 16", bps)
	}
	if ds := binary.LittleEndian.Uint32(gotWAVBytes[40:44]); ds != uint32(len(samples)*2) {
		t.Fatalf("wav dataSize=%d, want %d", ds, len(samples)*2)
	}

	// Buffer must be reset after Finalize
	if emptyText, err := tr.Finalize(context.Background()); err != nil || emptyText != "" {
		t.Fatalf("expected empty finalize after reset, got %q err=%v", emptyText, err)
	}

	// Second call hits 503 -> retryable ErrProviderUnavailable
	_ = tr.Write(context.Background(), samples)
	_, err = tr.Finalize(context.Background())
	if !errors.Is(err, httpx.ErrProviderUnavailable) || !httpx.IsRetryable(err) {
		t.Fatalf("expected retryable ErrProviderUnavailable, got %v", err)
	}
}
