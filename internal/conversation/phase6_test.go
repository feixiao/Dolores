package conversation

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/llm"
	"github.com/feixiao/Dolores/internal/provider/tts"
)

func TestPhase6MetricsFalseBargeInAndIdleTimeoutGuardrail(t *testing.T) {
	metrics := observability.NewMetrics()

	// Slow LLM so turn 1 stays in speaking state long enough to trigger false barge-in
	firstSent := make(chan struct{}, 1)
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"第一句正在播放。\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(600 * time.Millisecond):
		}
	}))
	defer llmSrv.Close()

	ttsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = w.Write(makeTonePCMBytes(24000, 440, 60))
	}))
	defer ttsSrv.Close()

	var finalizeCalls atomic.Int32
	fakeSTT := &scriptedSTT{
		onFinalize: func() string {
			if finalizeCalls.Add(1) == 1 {
				return "开始对话"
			}
			// Barge-in utterance produces empty transcript -> counted as false barge-in
			return ""
		},
	}

	p, err := NewPipeline(PipelineConfig{
		AccountID:           "acct-1",
		SessionID:           "sess-p6",
		FrameDuration:       2 * time.Millisecond,
		VADSilenceThreshold: 40 * time.Millisecond,
		BargeInDuration:     40 * time.Millisecond, // 2 frames
		BargeInMinRMS:       0.05,
		IdleTimeout:         60 * time.Millisecond,
		VAD:                 audio.NewEnergyVAD(0.05),
		STTClient:           fakeSTT,
		LLM:                 llm.Config{Provider: "openai", Endpoint: llmSrv.URL},
		TTS:                 tts.Config{Provider: "custom-chunked", Endpoint: ttsSrv.URL},
		Metrics:             metrics,
		FrameWriter: func([]byte, time.Duration) error {
			select {
			case firstSent <- struct{}{}:
			default:
			}
			return nil
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	frames := make(chan []int16, 32)
	done := make(chan error, 1)
	go func() {
		done <- p.FeedPCM16k(context.Background(), frames)
	}()

	// 1. Trigger turn 1
	for range 2 {
		frames <- makeSpeech16kFrame(0.3)
	}
	for range 2 {
		frames <- make([]int16, sttFrameSamples20ms)
	}

	select {
	case <-firstSent:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first audio frame")
	}

	// 2. Barge-in with noise that yields empty STT finalization -> false barge-in
	for range 3 {
		frames <- makeSpeech16kFrame(0.3)
	}
	for range 2 {
		frames <- make([]int16, sttFrameSamples20ms)
	}
	close(frames)

	if err := <-done; err != nil {
		t.Fatalf("FeedPCM16k: %v", err)
	}

	// 3. Silence should NOT refresh LastActiveAt, so after IdleTimeout IsIdleTimedOut becomes true
	time.Sleep(70 * time.Millisecond)
	if !p.IsIdleTimedOut(time.Now()) {
		t.Fatal("expected IsIdleTimedOut=true after silence beyond IdleTimeout")
	}

	p.Close()

	snap := metrics.Snapshot()
	if snap.BargeInTotal != 1 || snap.FalseBargeInTotal != 1 || snap.FalseBargeInRate != 1.0 {
		t.Fatalf("unexpected barge-in metrics: total=%d false=%d rate=%v",
			snap.BargeInTotal, snap.FalseBargeInTotal, snap.FalseBargeInRate)
	}
	if snap.Providers["llm"].Requests == 0 || snap.Providers["tts"].Requests == 0 {
		t.Fatalf("expected provider metrics recorded: %+v", snap.Providers)
	}
	if _, exists := snap.SessionActiveTasks["sess-p6"]; exists {
		t.Fatalf("expected session active tasks cleared after Close, got %+v", snap.SessionActiveTasks)
	}
}
