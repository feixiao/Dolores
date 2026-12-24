// S4 spike: Streaming STT (WS + segmented HTTP), LLM (SSE), and TTS (chunked HTTP)
// latency & cancellation verification.
//
// Usage:
//   go run ./spikes/s4-models                   # runs against built-in streaming mock server
//   go run ./spikes/s4-models -real-llm-url ... # probes real SSE LLM endpoint using DOLORES_LLM_KEY
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"github.com/yourname/dolores/spikes/s4-models/mockserver"
)

func main() {
	realLLMURL := flag.String("real-llm-url", "", "optional real SSE LLM endpoint (uses DOLORES_LLM_KEY)")
	realLLMModel := flag.String("real-llm-model", "", "model name for real LLM probe")
	flag.Parse()

	if *realLLMURL != "" {
		probeRealLLM(*realLLMURL, *realLLMModel, os.Getenv("DOLORES_LLM_KEY"))
		return
	}

	srv := mockserver.New(mockserver.Latencies{
		STTPartialDelay: 40 * time.Millisecond,
		STTFinalDelay:   120 * time.Millisecond,
		STTSegmentDelay: 280 * time.Millisecond,
		LLMTTFT:         300 * time.Millisecond,
		LLMTokenCadence: 25 * time.Millisecond,
		TTSTTFB:         180 * time.Millisecond,
		TTSChunkCadence: 10 * time.Millisecond,
	})
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	fmt.Println("=== S4.1 STT WebSocket Streaming ===")
	testSTTWS(srv.BaseURL())

	fmt.Println("\n=== S4.2 STT Segmented HTTP ===")
	testSTTSegment(client, srv.BaseURL())

	fmt.Println("\n=== S4.3 LLM SSE Streaming & Mid-Stream Cancel ===")
	testLLMSSE(client, srv.BaseURL(), srv)

	fmt.Println("\n=== S4.4 TTS Chunked HTTP Audio Streaming & Mid-Stream Cancel ===")
	testTTSChunked(client, srv.BaseURL(), srv)
}

func testSTTWS(baseURL string) {
	wsURL := "ws" + strings.TrimPrefix(baseURL, "http") + "/stt/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		log.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()

	// Send 15 x 20ms frames (300ms @ 16kHz int16 = 640B/frame)
	frame := make([]byte, 640)
	tStart := time.Now()
	var partialLat time.Duration
	partialCh := make(chan string, 1)
	finalCh := make(chan string, 1)

	go func() {
		for {
			var msg map[string]any
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
			switch msg["type"] {
			case "partial":
				partialLat = time.Since(tStart)
				partialCh <- fmt.Sprint(msg["text"])
			case "final":
				finalCh <- fmt.Sprint(msg["text"])
				return
			}
		}
	}()

	for range 15 {
		if err := conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
			log.Fatalf("ws write: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	tFinalize := time.Now()
	_ = conn.WriteJSON(map[string]string{"type": "finalize"})

	partial := <-partialCh
	finalText := <-finalCh
	finalLat := time.Since(tFinalize)
	fmt.Printf("  partial=%q (after %v)\n", partial, partialLat)
	fmt.Printf("  final  =%q (finalize->final %v)\n", finalText, finalLat)
}

func testSTTSegment(client *http.Client, baseURL string) {
	pcm := make([]byte, 16000*2) // 1s PCM
	t0 := time.Now()
	resp, err := client.Post(baseURL+"/stt/segment", "audio/pcm", bytes.NewReader(pcm))
	if err != nil {
		log.Fatalf("stt segment: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Text  string `json:"text"`
		Bytes int    `json:"bytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		log.Fatalf("decode: %v", err)
	}
	fmt.Printf("  final=%q bytes=%d latency=%v\n", out.Text, out.Bytes, time.Since(t0))
}

func testLLMSSE(client *http.Client, baseURL string, srv *mockserver.Server) {
	// Normal full stream
	t0 := time.Now()
	body, _ := json.Marshal(map[string]string{"prompt": "北京天气怎么样"})
	resp, err := client.Post(baseURL+"/llm/stream", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Fatalf("llm post: %v", err)
	}
	scanner := bufio.NewScanner(resp.Body)
	var ttft time.Duration
	var full strings.Builder
	var tokens int
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			break
		}
		var ev struct {
			Delta string `json:"delta"`
		}
		if json.Unmarshal([]byte(payload), &ev) == nil && ev.Delta != "" {
			if tokens == 0 {
				ttft = time.Since(t0)
			}
			tokens++
			full.WriteString(ev.Delta)
		}
	}
	resp.Body.Close()
	fmt.Printf("  full   : ttft=%v total=%v tokens=%d text=%q\n", ttft, time.Since(t0), tokens, full.String())

	// Mid-stream cancellation test
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/llm/stream", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp2, err := client.Do(req)
	if err != nil {
		log.Fatalf("llm cancel test post: %v", err)
	}
	sc2 := bufio.NewScanner(resp2.Body)
	var cancelStart time.Time
	toksBeforeCancel := 0
	for sc2.Scan() {
		if strings.HasPrefix(sc2.Text(), "data: ") {
			toksBeforeCancel++
			if toksBeforeCancel == 3 {
				cancelStart = time.Now()
				cancel()
			}
		}
	}
	cancelDrain := time.Since(cancelStart)
	resp2.Body.Close()
	time.Sleep(20 * time.Millisecond)
	fmt.Printf("  cancel : stopped after %d tokens, client_abort=%v, server_observed_cancels=%d\n",
		toksBeforeCancel, cancelDrain, srv.LLMCancelCount.Load())
}

func testTTSChunked(client *http.Client, baseURL string, srv *mockserver.Server) {
	body, _ := json.Marshal(map[string]string{"text": "今天北京天气晴朗，气温大约十八度。"})
	t0 := time.Now()
	resp, err := client.Post(baseURL+"/tts/stream", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Fatalf("tts post: %v", err)
	}
	buf := make([]byte, 960)
	var ttfb time.Duration
	var totalBytes int
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if totalBytes == 0 {
				ttfb = time.Since(t0)
			}
			totalBytes += n
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf("tts read: %v", err)
		}
	}
	resp.Body.Close()
	fmt.Printf("  full   : format=%q ttfb=%v total=%v bytes=%d\n",
		resp.Header.Get("Content-Type"), ttfb, time.Since(t0), totalBytes)

	// Mid-stream cancellation test
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/tts/stream", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp2, err := client.Do(req)
	if err != nil {
		log.Fatalf("tts cancel post: %v", err)
	}
	chunks := 0
	var cancelStart time.Time
	for {
		n, err := resp2.Body.Read(buf)
		if n > 0 {
			chunks++
			if chunks == 2 {
				cancelStart = time.Now()
				cancel()
			}
		}
		if err != nil {
			break
		}
	}
	cancelDrain := time.Since(cancelStart)
	resp2.Body.Close()
	time.Sleep(20 * time.Millisecond)
	fmt.Printf("  cancel : stopped after %d chunks, client_abort=%v, server_observed_cancels=%d\n",
		chunks, cancelDrain, srv.TTSCancelCount.Load())
}

func probeRealLLM(url, model, apiKey string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	payload, _ := json.Marshal(map[string]any{
		"model":  model,
		"stream": true,
		"messages": []map[string]string{
			{"role": "user", "content": "用一句话介绍你自己。"},
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	t0 := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("real llm request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		log.Fatalf("real llm status=%d body=%s", resp.StatusCode, string(b))
	}
	sc := bufio.NewScanner(resp.Body)
	var first time.Duration
	lines := 0
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data:") {
			if lines == 0 {
				first = time.Since(t0)
			}
			lines++
		}
	}
	fmt.Printf("real LLM probe: status=%d ttft=%v total=%v sse_events=%d\n",
		resp.StatusCode, first, time.Since(t0), lines)
}
