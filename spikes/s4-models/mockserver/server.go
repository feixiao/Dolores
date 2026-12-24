// Package mockserver implements realistic HTTP/SSE/WebSocket streaming STT, LLM, and TTS
// mock endpoints with configurable latencies and cancellation telemetry.
package mockserver

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type Latencies struct {
	STTPartialDelay time.Duration
	STTFinalDelay   time.Duration
	STTSegmentDelay time.Duration
	LLMTTFT         time.Duration
	LLMTokenCadence time.Duration
	TTSTTFB         time.Duration
	TTSChunkCadence time.Duration
}

type Server struct {
	HTTPServer     *httptest.Server
	Latencies      Latencies
	LLMCancelCount atomic.Int64
	TTSCancelCount atomic.Int64
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func New(lat Latencies) *Server {
	s := &Server{Latencies: lat}
	mux := http.NewServeMux()
	mux.HandleFunc("/stt/ws", s.handleSTTWS)
	mux.HandleFunc("/stt/segment", s.handleSTTSegment)
	mux.HandleFunc("/llm/stream", s.handleLLMStream)
	mux.HandleFunc("/tts/stream", s.handleTTSStream)
	s.HTTPServer = httptest.NewServer(mux)
	return s
}

func (s *Server) Close() {
	s.HTTPServer.Close()
}

func (s *Server) BaseURL() string {
	return s.HTTPServer.URL
}

func (s *Server) handleSTTWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var totalBytes int
	partialSent := false
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if mt == websocket.BinaryMessage {
			totalBytes += len(data)
			if !partialSent && totalBytes >= 3200 { // ~100ms @ 16kHz int16
				partialSent = true
				if s.Latencies.STTPartialDelay > 0 {
					time.Sleep(s.Latencies.STTPartialDelay)
				}
				_ = conn.WriteJSON(map[string]any{
					"type": "partial",
					"text": "你好，请问今天",
				})
			}
			continue
		}
		// Control text message
		var ctrl struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(data, &ctrl) == nil && ctrl.Type == "finalize" {
			if s.Latencies.STTFinalDelay > 0 {
				time.Sleep(s.Latencies.STTFinalDelay)
			}
			_ = conn.WriteJSON(map[string]any{
				"type":  "final",
				"text":  "你好，请问今天北京天气怎么样？",
				"bytes": totalBytes,
			})
			return
		}
	}
}

func (s *Server) handleSTTSegment(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.Latencies.STTSegmentDelay > 0 {
		select {
		case <-time.After(s.Latencies.STTSegmentDelay):
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"text":  "你好，请问今天北京天气怎么样？",
		"bytes": len(body),
	})
}

func (s *Server) handleLLMStream(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prompt string `json:"prompt"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	if s.Latencies.LLMTTFT > 0 {
		select {
		case <-time.After(s.Latencies.LLMTTFT):
		case <-r.Context().Done():
			s.LLMCancelCount.Add(1)
			return
		}
	}

	tokens := []string{
		"今天", "北京", "天气", "晴朗", "，",
		"气温", "大约", "十", "八", "度", "。",
		"微风", "徐徐", "，", "非常", "适合", "出门", "散步", "。",
	}
	for _, tok := range tokens {
		select {
		case <-r.Context().Done():
			s.LLMCancelCount.Add(1)
			return
		default:
		}
		chunk, _ := json.Marshal(map[string]any{"delta": tok})
		fmt.Fprintf(w, "data: %s\n\n", chunk)
		flusher.Flush()
		if s.Latencies.LLMTokenCadence > 0 {
			select {
			case <-time.After(s.Latencies.LLMTokenCadence):
			case <-r.Context().Done():
				s.LLMCancelCount.Add(1)
				return
			}
		}
	}
	usage, _ := json.Marshal(map[string]any{
		"usage": map[string]int{"prompt_tokens": 24, "completion_tokens": len(tokens)},
	})
	fmt.Fprintf(w, "data: %s\n\n", usage)
	fmt.Fprintf(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func (s *Server) handleTTSStream(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	if s.Latencies.TTSTTFB > 0 {
		select {
		case <-time.After(s.Latencies.TTSTTFB):
		case <-r.Context().Done():
			s.TTSCancelCount.Add(1)
			return
		}
	}

	// Stream 24kHz mono int16 PCM in 20ms chunks (480 samples = 960 bytes) for 600ms (30 chunks)
	w.Header().Set("Content-Type", "audio/pcm;rate=24000;channels=1;bits=16")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	const sr = 24000
	const chunkSamples = 480
	buf := make([]byte, chunkSamples*2)
	var phase float64

	for range 30 {
		select {
		case <-r.Context().Done():
			s.TTSCancelCount.Add(1)
			return
		default:
		}
		for i := range chunkSamples {
			val := int16(0.28 * 32767.0 * math.Sin(2*math.Pi*520*phase))
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(val))
			phase += 1.0 / float64(sr)
		}
		if _, err := w.Write(buf); err != nil {
			s.TTSCancelCount.Add(1)
			return
		}
		flusher.Flush()
		if s.Latencies.TTSChunkCadence > 0 {
			select {
			case <-time.After(s.Latencies.TTSChunkCadence):
			case <-r.Context().Done():
				s.TTSCancelCount.Add(1)
				return
			}
		}
	}
}
