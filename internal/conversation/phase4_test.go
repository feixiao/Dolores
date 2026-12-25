package conversation

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
	"github.com/feixiao/Dolores/internal/provider/llm"
	"github.com/feixiao/Dolores/internal/provider/tts"
)

func TestPhase4MultiTurnSerializationAndResume(t *testing.T) {
	store := memory.NewMemStore()
	_, _ = store.CreateSession(context.Background(), memory.Session{
		ID:        "sess-mt",
		AccountID: "acct-1",
		RoomName:  "room-1",
	})

	var (
		mu          sync.Mutex
		seenHistory [][]llm.ChatMessage
	)
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []llm.ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		seenHistory = append(seenHistory, req.Messages)
		turnIdx := len(seenHistory)
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		b, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{{"delta": map[string]any{"content": fmt.Sprintf("第%d轮回复。", turnIdx)}}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", b)
	}))
	defer llmSrv.Close()

	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = w.Write(makeTonePCMBytes(24000, 440, 20))
	}))
	defer ttsSrv.Close()

	p1, err := NewPipeline(PipelineConfig{
		AccountID:     "acct-1",
		SessionID:     "sess-mt",
		Store:         store,
		FrameDuration: 2 * time.Millisecond,
		STTClient:     &stubSTT{},
		LLM:           llm.Config{Provider: "openai", Endpoint: llmSrv.URL},
		TTS:           tts.Config{Provider: "custom-chunked", Endpoint: ttsSrv.URL},
		FrameWriter:   func([]byte, time.Duration) error { return nil },
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline p1: %v", err)
	}

	m1, err := p1.ProcessTurn(context.Background(), "我叫小明", time.Now(), time.Now())
	if err != nil || m1.TurnID != 1 {
		t.Fatalf("turn 1: m=%+v err=%v", m1, err)
	}
	m2, err := p1.ProcessTurn(context.Background(), "我叫什么名字", time.Now(), time.Now())
	if err != nil || m2.TurnID != 2 {
		t.Fatalf("turn 2: m=%+v err=%v", m2, err)
	}
	p1.Close()

	// Resume session in a new Pipeline instance backed by the same Store
	p2, err := NewPipeline(PipelineConfig{
		AccountID:     "acct-1",
		SessionID:     "sess-mt",
		Store:         store,
		FrameDuration: 2 * time.Millisecond,
		STTClient:     &stubSTT{},
		LLM:           llm.Config{Provider: "openai", Endpoint: llmSrv.URL},
		TTS:           tts.Config{Provider: "custom-chunked", Endpoint: ttsSrv.URL},
		FrameWriter:   func([]byte, time.Duration) error { return nil },
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline p2: %v", err)
	}
	defer p2.Close()

	m3, err := p2.ProcessTurn(context.Background(), "继续聊聊", time.Now(), time.Now())
	if err != nil || m3.TurnID != 3 {
		t.Fatalf("resumed turn 3: m=%+v err=%v", m3, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenHistory) != 3 {
		t.Fatalf("expected 3 LLM calls, got %d", len(seenHistory))
	}
	// Turn 3 must include turn 1 (user+assistant), turn 2 (user+assistant), and turn 3 (user) = 5 messages
	if len(seenHistory[2]) != 5 {
		t.Fatalf("resumed turn 3 messages=%d, want 5: %+v", len(seenHistory[2]), seenHistory[2])
	}
}

func TestPhase4BargeInFlushLateDropAndInterruptedMemory(t *testing.T) {
	store := memory.NewMemStore()
	_, _ = store.CreateSession(context.Background(), memory.Session{
		ID:        "sess-barge",
		AccountID: "acct-1",
		RoomName:  "room-barge",
	})

	// Mock LLM: turn 1 emits 2 sentences slowly so we can barge in after sentence 1 is spoken
	var (
		mu              sync.Mutex
		turn2Messages   []llm.ChatMessage
		llmCallCount    atomic.Int32
		sentFirstAudio  = make(chan struct{}, 1)
	)
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []llm.ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		call := llmCallCount.Add(1)
		if call == 2 {
			mu.Lock()
			turn2Messages = req.Messages
			mu.Unlock()
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		if call == 1 {
			// Sentence 1 emitted immediately
			b1, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"delta": map[string]any{"content": "第一句已经说完。"}}},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b1)
			if flusher != nil {
				flusher.Flush()
			}
			// Wait before sentence 2 so barge-in interrupts mid-turn
			select {
			case <-r.Context().Done():
				return
			case <-time.After(800 * time.Millisecond):
			}
			b2, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"delta": map[string]any{"content": "第二句不应该被记住。"}}},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b2)
			_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}

		b, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{{"delta": map[string]any{"content": "好的，已收到插话。"}}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer llmSrv.Close()

	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		// 60ms of 24kHz PCM so multiple Opus frames are paced
		_, _ = w.Write(makeTonePCMBytes(24000, 440, 60))
	}))
	defer ttsSrv.Close()

	var (
		evMu       sync.Mutex
		flushEvs   []livekit.PlaybackFlushPayload
		sttTurnNum atomic.Int32
	)
	fakeSTT := &scriptedSTT{
		onFinalize: func() string {
			if sttTurnNum.Add(1) == 1 {
				return "请讲个长故事"
			}
			return "停一下换个话题"
		},
	}

	p, err := NewPipeline(PipelineConfig{
		AccountID:           "acct-1",
		SessionID:           "sess-barge",
		Store:               store,
		FrameDuration:       2 * time.Millisecond,
		VADSilenceThreshold: 40 * time.Millisecond, // 2 frames
		BargeInDuration:     60 * time.Millisecond, // 3 frames
		BargeInMinRMS:       0.05,
		VAD:                 audio.NewEnergyVAD(0.05),
		STTClient:           fakeSTT,
		LLM:                 llm.Config{Provider: "openai", Endpoint: llmSrv.URL},
		TTS:                 tts.Config{Provider: "custom-chunked", Endpoint: ttsSrv.URL},
		FrameWriter: func([]byte, time.Duration) error {
			select {
			case sentFirstAudio <- struct{}{}:
			default:
			}
			return nil
		},
		EventSink: func(env livekit.Envelope) {
			if env.Type == livekit.EventPlaybackFlush {
				pl, _ := livekit.DecodePayload[livekit.PlaybackFlushPayload](env)
				evMu.Lock()
				flushEvs = append(flushEvs, pl)
				evMu.Unlock()
			}
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer p.Close()

	frames := make(chan []int16, 64)
	feedDone := make(chan error, 1)
	go func() {
		feedDone <- p.FeedPCM16k(context.Background(), frames)
	}()

	// 1. Trigger turn 1: 3 speech frames + 3 silence frames
	for range 3 {
		frames <- makeSpeech16kFrame(0.3)
	}
	for range 3 {
		frames <- make([]int16, sttFrameSamples20ms)
	}

	// Wait until turn 1 has emitted at least one Opus frame (now in StateSpeaking)
	select {
	case <-sentFirstAudio:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for turn 1 first audio")
	}

	// 2. Barge in while speaking: send 4 loud speech frames (>= 60ms BargeInDuration), then 3 silence frames
	for range 4 {
		frames <- makeSpeech16kFrame(0.4)
	}
	for range 3 {
		frames <- make([]int16, sttFrameSamples20ms)
	}
	close(frames)

	if err := <-feedDone; err != nil {
		t.Fatalf("FeedPCM16k: %v", err)
	}

	// Verify playback.flush with reason="barge_in" was emitted
	evMu.Lock()
	gotFlush := false
	for _, f := range flushEvs {
		if f.Reason == "barge_in" {
			gotFlush = true
		}
	}
	evMu.Unlock()
	if !gotFlush {
		t.Fatalf("expected playback.flush with reason=barge_in, got %+v", flushEvs)
	}

	// Verify turn 2 LLM saw turn 1 assistant text ONLY for spoken sentence 1, annotated [interrupted by user]
	mu.Lock()
	t2Msgs := append([]llm.ChatMessage(nil), turn2Messages...)
	mu.Unlock()
	foundInterrupted := false
	for _, m := range t2Msgs {
		if m.Role == "assistant" {
			if strings.Contains(m.Content, "第二句") {
				t.Fatalf("unspoken sentence 2 leaked into memory: %q", m.Content)
			}
			if strings.Contains(m.Content, "第一句已经说完") && strings.Contains(m.Content, "[interrupted by user]") {
				foundInterrupted = true
			}
		}
	}
	if !foundInterrupted {
		t.Fatalf("expected interrupted turn 1 assistant message in turn 2 context, got %+v", t2Msgs)
	}
}

func TestPhase4SessionResetClearsShortTermMemory(t *testing.T) {
	p, err := NewPipeline(PipelineConfig{
		AccountID: "acct-1",
		SessionID: "sess-reset",
		STTClient: &stubSTT{},
		LLMClient: &stubLLM{reply: "hello"},
		TTSClient: &stubTTS{},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer p.Close()

	_, err = p.ProcessTurn(context.Background(), "hi", time.Now(), time.Now())
	if err != nil {
		t.Fatalf("ProcessTurn: %v", err)
	}
	_, _, turnsBefore := p.ShortTerm().Snapshot()
	if len(turnsBefore) != 2 {
		t.Fatalf("expected 2 turns before reset, got %d", len(turnsBefore))
	}

	verBefore := p.TurnVersion()
	p.ResetSession()
	if p.TurnVersion() <= verBefore {
		t.Fatalf("expected turnVersion to increment on ResetSession")
	}
	_, _, turnsAfter := p.ShortTerm().Snapshot()
	if len(turnsAfter) != 0 {
		t.Fatalf("expected 0 turns after ResetSession, got %d", len(turnsAfter))
	}
}

type scriptedSTT struct {
	onFinalize func() string
}

func (s *scriptedSTT) Write(context.Context, []int16) error { return nil }
func (s *scriptedSTT) Finalize(context.Context) (string, error) {
	if s.onFinalize != nil {
		return s.onFinalize(), nil
	}
	return "", nil
}
func (s *scriptedSTT) Close() error { return nil }

type stubLLM struct{ reply string }

func (s *stubLLM) Chat(_ context.Context, _ *llm.ChatRequest, fn llm.StreamFunc) (*llm.ChatResponse, error) {
	if fn != nil {
		_ = fn(s.reply, false)
		_ = fn("", true)
	}
	return &llm.ChatResponse{Content: s.reply, FinishReason: "stop"}, nil
}

type stubTTS struct{}

func (s *stubTTS) Synthesize(context.Context, *tts.SynthesizeOptions) (*tts.SynthesizeResult, error) {
	return &tts.SynthesizeResult{SampleRate: 24000, Channels: 1, Format: "pcm"}, nil
}
func (s *stubTTS) SynthesizeStream(context.Context, *tts.SynthesizeOptions, tts.ChunkFunc) (tts.AudioMeta, error) {
	return tts.AudioMeta{SampleRate: 24000, Channels: 1, Format: "pcm"}, nil
}
