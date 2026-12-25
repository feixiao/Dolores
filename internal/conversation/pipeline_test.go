package conversation

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/config"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/provider/httpx"
	"github.com/feixiao/Dolores/internal/provider/llm"
	"github.com/feixiao/Dolores/internal/provider/stt"
	"github.com/feixiao/Dolores/internal/provider/tts"
)

func TestSentenceSplitterAndTextCleaner(t *testing.T) {
	sp := NewSentenceSplitter(120)

	// Streaming first-clause split on Chinese comma, then full sentence split, preserving decimals/abbr/URLs
	deltas := []string{
		"今天北京天气非常晴朗，",
		"温度是 3.",
		"14 度，由 Dr.",
		" Smith 发布于 https://example.com/weather.html。",
		"明天会更暖和！",
	}
	var got []string
	for _, d := range deltas {
		got = append(got, sp.Push(d)...)
	}
	if rem := sp.Flush(); rem != "" {
		got = append(got, rem)
	}
	if len(got) != 3 {
		t.Fatalf("got %d segments %q, want 3", len(got), got)
	}
	if got[0] != "今天北京天气非常晴朗，" {
		t.Fatalf("first clause = %q", got[0])
	}
	if !strings.Contains(got[1], "3.14") || !strings.Contains(got[1], "Dr. Smith") || !strings.Contains(got[1], "https://example.com/weather.html") {
		t.Fatalf("second sentence unexpectedly split decimal/abbr/URL: %q", got[1])
	}
	if got[2] != "明天会更暖和！" {
		t.Fatalf("third sentence = %q", got[2])
	}

	// TextCleaner strips markdown, fenced code blocks, URLs, and emojis without panicking
	cl := NewTextCleaner()
	dirty := "## 天气预报\n**晴朗** 😊 详情见 [链接](https://example.com/a) 或 https://foo.bar/baz\n```go\nfmt.Println(1)\n```\n`inline` 价格 $10。"
	cleaned := cl.Clean(dirty)
	for _, forbidden := range []string{"##", "**", "😊", "https://", "fmt.Println", "`"} {
		if strings.Contains(cleaned, forbidden) {
			t.Errorf("cleaned %q still contains %q", cleaned, forbidden)
		}
	}
	for _, want := range []string{"天气预报", "晴朗", "链接", "inline", "$10"} {
		if !strings.Contains(cleaned, want) {
			t.Errorf("cleaned %q missing %q", cleaned, want)
		}
	}
}

func makeTonePCMBytes(sampleRate int, freq float64, durMs int) []byte {
	n := sampleRate * durMs / 1000
	out := make([]byte, n*2)
	for i := range n {
		s := int16(0.25 * 32767.0 * math.Sin(2*math.Pi*freq*float64(i)/float64(sampleRate)))
		binary.LittleEndian.PutUint16(out[i*2:], uint16(s))
	}
	return out
}

func makeSpeech16kFrame(amp float64) []int16 {
	out := make([]int16, sttFrameSamples20ms)
	for i := range out {
		out[i] = int16(amp * 32767.0 * math.Sin(2*math.Pi*440*float64(i)/float64(sttSampleRate)))
	}
	return out
}

func TestPipelineMockServersEndToEndStreamingOrderedAndMetrics(t *testing.T) {
	// 1. Mock WS STT server
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	sttSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
					_ = conn.WriteJSON(map[string]any{"type": "partial", "text": "北京天气"})
				}
			} else if mt == websocket.TextMessage && strings.Contains(string(data), "finalize") {
				time.Sleep(15 * time.Millisecond)
				_ = conn.WriteJSON(map[string]any{"type": "final", "text": "北京天气怎么样"})
				return
			}
		}
	}))
	defer sttSrv.Close()

	// 2. Mock SSE LLM server producing 2 sentences
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		chunks := []string{"今天北京天气晴朗，", "气温大约十八度。", "适合出门散步！"}
		for _, c := range chunks {
			time.Sleep(10 * time.Millisecond)
			b, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"delta": map[string]any{"content": c}}},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		}
		u, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{{"delta": map[string]any{}, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", u)
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer llmSrv.Close()

	// 3. Mock chunked TTS server: intentionally makes sentence #0 slower than sentence #1
	// to prove downlink preserves strict sentence ordering (0 -> 1 -> 2).
	var maxInFlight atomic.Int32
	var inFlight atomic.Int32
	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		var req struct {
			Input string `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		// Sentence 0 takes 40ms, sentence 1 takes 5ms -> finishes out of order, must play in order
		if strings.Contains(req.Input, "晴朗") {
			time.Sleep(40 * time.Millisecond)
		} else {
			time.Sleep(5 * time.Millisecond)
		}
		w.Header().Set("Content-Type", "audio/pcm")
		pcm := makeTonePCMBytes(24000, 440, 40) // 40ms @ 24kHz
		_, _ = w.Write(pcm[:len(pcm)/2])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = w.Write(pcm[len(pcm)/2:])
	}))
	defer ttsSrv.Close()

	var (
		mu       sync.Mutex
		events   []livekit.Envelope
		opusPkts int
	)

	p, err := NewPipeline(PipelineConfig{
		SessionID:           "sess-e2e",
		FrameDuration:       2 * time.Millisecond, // fast pacing for deterministic unit test
		VADSilenceThreshold: 60 * time.Millisecond,
		MaxTTSConcurrency:   2,
		VAD:                 audio.NewEnergyVAD(0.05),
		STT: stt.Config{
			Provider:   "sherpa-onnx-ws",
			Endpoint:   "ws" + strings.TrimPrefix(sttSrv.URL, "http"),
			SampleRate: 16000,
		},
		LLM: llm.Config{
			Provider: "openai",
			Endpoint: llmSrv.URL,
			Model:    "test-model",
		},
		TTS: tts.Config{
			Provider:   "custom-chunked",
			Endpoint:   ttsSrv.URL,
			SampleRate: 24000,
			Format:     "pcm",
		},
		FrameWriter: func(opus []byte, dur time.Duration) error {
			mu.Lock()
			opusPkts++
			mu.Unlock()
			return nil
		},
		EventSink: func(env livekit.Envelope) {
			mu.Lock()
			events = append(events, env)
			mu.Unlock()
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer p.Close()

	// Feed 4 speech frames (80ms) + 4 silence frames (80ms >= 60ms VADSilenceThreshold)
	frames := make(chan []int16, 16)
	for range 4 {
		frames <- makeSpeech16kFrame(0.3)
	}
	for range 4 {
		frames <- make([]int16, sttFrameSamples20ms)
	}
	close(frames)

	if err := p.FeedPCM16k(context.Background(), frames); err != nil {
		t.Fatalf("FeedPCM16k: %v", err)
	}

	m := p.LastMetrics()
	if m.Transcript != "北京天气怎么样" {
		t.Fatalf("transcript=%q, want 北京天气怎么样", m.Transcript)
	}
	if m.SentencesSynthesized != 3 || m.SentencesFailed != 0 || m.TTSFallback {
		t.Fatalf("unexpected sentence counts: ok=%d fail=%d fallback=%v", m.SentencesSynthesized, m.SentencesFailed, m.TTSFallback)
	}
	if m.FirstAudioLatency <= 0 || m.STTLatency <= 0 || m.LLMFirstClauseLat <= 0 || m.TTSFirstByteLat <= 0 {
		t.Fatalf("latency metrics not populated: firstAudio=%v stt=%v llm=%v tts=%v",
			m.FirstAudioLatency, m.STTLatency, m.LLMFirstClauseLat, m.TTSFirstByteLat)
	}
	if m.LLMUsage.TotalTokens != 30 {
		t.Fatalf("usage=%+v, want 30 total tokens", m.LLMUsage)
	}
	if maxInFlight.Load() > 2 {
		t.Fatalf("TTS concurrency exceeded guardrail: maxInFlight=%d > 2", maxInFlight.Load())
	}

	// Verify strict ordered playback in Pacer.Progress()
	prog := p.pacer.Progress()
	if len(prog) != 3 {
		t.Fatalf("pacer progress len=%d, want 3", len(prog))
	}
	for i, sp := range prog {
		if sp.SentenceIndex != i || !sp.Completed || sp.FramesSent == 0 {
			t.Fatalf("progress[%d] = %+v", i, sp)
		}
		if i > 0 && sp.StartedAt.Before(prog[i-1].CompletedAt) {
			t.Fatalf("sentence %d started before sentence %d completed (out-of-order downlink)", i, i-1)
		}
	}

	mu.Lock()
	gotPkts := opusPkts
	gotEvents := append([]livekit.Envelope(nil), events...)
	mu.Unlock()
	if gotPkts < 3 {
		t.Fatalf("expected >= 3 encoded Opus packets, got %d", gotPkts)
	}

	// Verify required DataChannel event types and state transitions
	var states []string
	var sawUserFinal, sawAssistantFinal bool
	for _, ev := range gotEvents {
		switch ev.Type {
		case livekit.EventStateChanged:
			pl, _ := livekit.DecodePayload[livekit.StateChangedPayload](ev)
			states = append(states, pl.State)
		case livekit.EventTranscriptUser:
			pl, _ := livekit.DecodePayload[livekit.TranscriptUserPayload](ev)
			if pl.Final && pl.Text == "北京天气怎么样" {
				sawUserFinal = true
			}
		case livekit.EventAssistantText:
			pl, _ := livekit.DecodePayload[livekit.AssistantTextPayload](ev)
			if pl.Final {
				sawAssistantFinal = true
			}
		}
	}
	if !sawUserFinal || !sawAssistantFinal {
		t.Fatalf("missing transcript/assistant final events: user=%v assistant=%v", sawUserFinal, sawAssistantFinal)
	}
	if strings.Join(states, "->") != "thinking->speaking->listening" {
		t.Fatalf("unexpected state transitions: %v", states)
	}
	t.Logf("Phase 3 mock E2E latency: stt=%v llm_first_clause=%v tts_ttfb=%v first_audio=%v total=%v",
		m.STTLatency, m.LLMFirstClauseLat, m.TTSFirstByteLat, m.FirstAudioLatency, m.TotalLatency)
}

func TestPipelineTTSFailureFallbackToText(t *testing.T) {
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		b, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{{"delta": map[string]any{"content": "这是文字回退测试。"}}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", b)
	}))
	defer llmSrv.Close()

	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "tts unavailable", http.StatusServiceUnavailable)
	}))
	defer ttsSrv.Close()

	var (
		mu     sync.Mutex
		events []livekit.Envelope
	)
	p, err := NewPipeline(PipelineConfig{
		SessionID: "sess-fallback",
		STTClient: &stubSTT{},
		LLM:       llm.Config{Provider: "openai", Endpoint: llmSrv.URL},
		TTS:       tts.Config{Provider: "custom-chunked", Endpoint: ttsSrv.URL},
		EventSink: func(env livekit.Envelope) {
			mu.Lock()
			events = append(events, env)
			mu.Unlock()
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer p.Close()

	m, err := p.ProcessTurn(context.Background(), "测试回退", time.Now(), time.Now())
	if err != nil {
		t.Fatalf("ProcessTurn should succeed with text fallback when TTS fails, got %v", err)
	}
	if !m.TTSFallback || m.SentencesFailed != 1 || m.SentencesSynthesized != 0 {
		t.Fatalf("unexpected fallback metrics: %+v", m)
	}

	var sawTTSError, sawTextFallback bool
	mu.Lock()
	for _, ev := range events {
		if ev.Type == livekit.EventError {
			pl, _ := livekit.DecodePayload[livekit.ErrorPayload](ev)
			if pl.Code == "tts_failed" && pl.Retryable {
				sawTTSError = true
			}
		}
		if ev.Type == livekit.EventAssistantText {
			pl, _ := livekit.DecodePayload[livekit.AssistantTextPayload](ev)
			if pl.Final && pl.Text == "这是文字回退测试。" {
				sawTextFallback = true
			}
		}
	}
	mu.Unlock()
	if !sawTTSError || !sawTextFallback {
		t.Fatalf("expected tts_failed error and assistant.text fallback: err=%v text=%v", sawTTSError, sawTextFallback)
	}
}

func TestPipelineTimeoutAndCancellation(t *testing.T) {
	// 1. LLM Timeout path -> error event with Retryable=true
	slowLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(400 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer slowLLM.Close()

	var (
		mu     sync.Mutex
		events []livekit.Envelope
	)
	p, err := NewPipeline(PipelineConfig{
		SessionID: "sess-timeout",
		STTClient: &stubSTT{},
		LLM: llm.Config{
			Provider:         "openai",
			Endpoint:         slowLLM.URL,
			FirstByteTimeout: 50 * time.Millisecond,
			RequestTimeout:   time.Second,
		},
		TTS: tts.Config{Provider: "custom-chunked", Endpoint: slowLLM.URL},
		EventSink: func(env livekit.Envelope) {
			mu.Lock()
			events = append(events, env)
			mu.Unlock()
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer p.Close()

	_, err = p.ProcessTurn(context.Background(), "超时测试", time.Now(), time.Now())
	if !errors.Is(err, httpx.ErrTimeout) {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
	var sawLLMError bool
	mu.Lock()
	for _, ev := range events {
		if ev.Type == livekit.EventError {
			pl, _ := livekit.DecodePayload[livekit.ErrorPayload](ev)
			if pl.Code == "llm_failed" && pl.Retryable {
				sawLLMError = true
			}
		}
	}
	mu.Unlock()
	if !sawLLMError {
		t.Fatal("expected retryable llm_failed error event")
	}

	// 2. Active turn CancelTurn emits playback.flush and cancels in-flight LLM
	var canceledOnServer atomic.Int32
	streamLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for i := range 20 {
			select {
			case <-r.Context().Done():
				canceledOnServer.Add(1)
				return
			case <-time.After(25 * time.Millisecond):
			}
			b, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"delta": map[string]any{"content": fmt.Sprintf("第%d句。", i)}}},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer streamLLM.Close()

	var flushSeen atomic.Bool
	p2, err := NewPipeline(PipelineConfig{
		SessionID: "sess-cancel",
		STTClient: &stubSTT{},
		LLM:       llm.Config{Provider: "openai", Endpoint: streamLLM.URL},
		TTS:       tts.Config{Provider: "custom-chunked", Endpoint: streamLLM.URL},
		EventSink: func(env livekit.Envelope) {
			if evType := env.Type; evType == livekit.EventPlaybackFlush {
				flushSeen.Store(true)
			}
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline p2: %v", err)
	}
	defer p2.Close()

	errCh := make(chan error, 1)
	go func() {
		_, err := p2.ProcessTurn(context.Background(), "取消测试", time.Now(), time.Now())
		errCh <- err
	}()
	time.Sleep(60 * time.Millisecond)
	p2.CancelTurn("user_cancel")

	select {
	case turnErr := <-errCh:
		if !errors.Is(turnErr, context.Canceled) && !errors.Is(turnErr, httpx.ErrCanceled) {
			t.Fatalf("expected canceled turn error, got %v", turnErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ProcessTurn did not abort promptly on CancelTurn")
	}
	if !flushSeen.Load() {
		t.Fatal("expected playback.flush event on CancelTurn")
	}
	time.Sleep(40 * time.Millisecond)
	if canceledOnServer.Load() < 1 {
		t.Fatal("expected LLM server to observe cancellation")
	}
}

func TestPipelineConfigFromAppConfig(t *testing.T) {
	cfg := &config.Config{
		Audio: config.AudioConfig{
			SampleRate:           48000,
			Channels:             1,
			FrameDuration:        20 * time.Millisecond,
			VADSilenceThreshold:  500 * time.Millisecond,
			MaxUtteranceDuration: 45 * time.Second,
		},
		Session:    config.SessionConfig{IdleTimeout: 3 * time.Minute},
		Guardrails: config.GuardrailsConfig{MaxLLMTokens: 512, MaxTTSChars: 1500, MaxProviderConcurrencyPerSes: 2},
		Providers: config.ProvidersConfig{
			STT: &config.ProviderConfig{Kind: "sherpa-onnx-ws", Endpoint: "ws://localhost:8080", Language: "zh", SampleRate: 16000},
			LLM: &config.ProviderConfig{Kind: "openai", Endpoint: "http://localhost:1234/v1/chat/completions", Model: "qwen"},
			TTS: &config.ProviderConfig{Kind: "custom-chunked", Endpoint: "http://localhost:5000/v1/audio/speech", Voice: "alloy", AudioFormat: "pcm", SampleRate: 24000},
		},
	}
	pcfg, err := PipelineConfigFromAppConfig(cfg)
	if err != nil {
		t.Fatalf("PipelineConfigFromAppConfig: %v", err)
	}
	if pcfg.STT.Language != "zh" || pcfg.LLM.Model != "qwen" || pcfg.TTS.Voice != "alloy" || pcfg.MaxTTSConcurrency != 2 {
		t.Fatalf("unexpected mapped config: %+v", pcfg)
	}

	// Missing providers returns error
	cfg.Providers.TTS = nil
	if _, err := PipelineConfigFromAppConfig(cfg); err == nil {
		t.Fatal("expected error when providers.tts is nil")
	}
}

type stubSTT struct{}

func (s *stubSTT) Write(context.Context, []int16) error      { return nil }
func (s *stubSTT) Finalize(context.Context) (string, error)  { return "", nil }
func (s *stubSTT) Close() error                              { return nil }
