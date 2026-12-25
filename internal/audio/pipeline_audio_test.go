package audio

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"
)

func genSine(sampleRate int, freq float64, amp float64, samples int) []int16 {
	out := make([]int16, samples)
	for i := range samples {
		out[i] = int16(amp * 32767.0 * math.Sin(2*math.Pi*freq*float64(i)/float64(sampleRate)))
	}
	return out
}

func TestSoxrResamplerDownUpAndPassthrough(t *testing.T) {
	// 48k -> 16k
	rsDown, err := NewSoxrResampler(48000, 16000)
	if err != nil {
		t.Fatalf("NewSoxrResampler 48k->16k: %v", err)
	}
	defer rsDown.Close()

	in48 := genSine(48000, 440, 0.5, 4800) // 100ms
	// Prime SOXR_MQ filter delay, then verify steady-state 3:1 output length and RMS.
	if _, err := rsDown.Process(in48); err != nil {
		t.Fatalf("Process prime 48k->16k: %v", err)
	}
	out16, err := rsDown.Process(in48)
	if err != nil {
		t.Fatalf("Process steady 48k->16k: %v", err)
	}
	if len(out16) < 1550 || len(out16) > 1650 {
		t.Fatalf("unexpected steady-state 16k output length %d (want ~1600)", len(out16))
	}
	if rms := FrameRMS(out16); rms < 0.25 {
		t.Fatalf("unexpectedly low resampled RMS %.4f", rms)
	}
	if err := rsDown.Reset(); err != nil {
		t.Fatalf("Reset: %v", err)
	}

	// 24k -> 48k
	rsUp, err := NewSoxrResampler(24000, 48000)
	if err != nil {
		t.Fatalf("NewSoxrResampler 24k->48k: %v", err)
	}
	defer rsUp.Close()

	in24 := genSine(24000, 440, 0.4, 2400) // 100ms
	if _, err := rsUp.Process(in24); err != nil {
		t.Fatalf("Process prime 24k->48k: %v", err)
	}
	out48, err := rsUp.Process(in24)
	if err != nil {
		t.Fatalf("Process steady 24k->48k: %v", err)
	}
	if len(out48) < 4700 || len(out48) > 4900 {
		t.Fatalf("unexpected steady-state 48k output length %d (want ~4800)", len(out48))
	}

	// Passthrough
	rsSame, err := NewSoxrResampler(48000, 48000)
	if err != nil {
		t.Fatalf("NewSoxrResampler passthrough: %v", err)
	}
	defer rsSame.Close()
	sameOut, err := rsSame.Process(in48[:100])
	if err != nil || len(sameOut) != 100 {
		t.Fatalf("passthrough len=%d err=%v", len(sameOut), err)
	}
}

func TestWebRTCVADAndEnergyVAD(t *testing.T) {
	silence := make([]int16, FrameSamples16k20ms)
	tone := genSine(SampleRate16k, 440, 0.3, FrameSamples16k20ms)

	ev := NewEnergyVAD(0.02)
	if active, err := ev.Process(SampleRate16k, silence); err != nil || active {
		t.Fatalf("EnergyVAD silence: active=%v err=%v", active, err)
	}
	if active, err := ev.Process(SampleRate16k, tone); err != nil || !active {
		t.Fatalf("EnergyVAD tone: active=%v err=%v", active, err)
	}

	wv, err := NewWebRTCVAD(VADModeListening, 0.05)
	if err != nil {
		t.Fatalf("NewWebRTCVAD: %v", err)
	}
	defer wv.Close()
	if active, err := wv.Process(SampleRate16k, silence); err != nil || active {
		t.Fatalf("WebRTCVAD silence: active=%v err=%v", active, err)
	}
	// Quiet tone below RMS gate should be suppressed.
	quiet := genSine(SampleRate16k, 440, 0.01, FrameSamples16k20ms)
	if active, err := wv.Process(SampleRate16k, quiet); err != nil || active {
		t.Fatalf("WebRTCVAD quiet below minRMS: active=%v err=%v", active, err)
	}
}

func TestPacerCadenceProgressAndFlush(t *testing.T) {
	var (
		mu         sync.Mutex
		frames     [][]byte
		timestamps []time.Time
	)
	pacer, err := NewPacer(func(opus []byte, dur time.Duration) error {
		mu.Lock()
		frames = append(frames, opus)
		timestamps = append(timestamps, time.Now())
		mu.Unlock()
		return nil
	}, PacerConfig{
		FrameDuration: 5 * time.Millisecond,
		SampleRate:    SampleRate48k,
		Channels:      ChannelsMono,
	})
	if err != nil {
		t.Fatalf("NewPacer: %v", err)
	}
	defer pacer.Close()

	// 2.5 frames = 2400 samples -> 2 frames on WriteSentence + 1 padded frame on FinishSentence
	pcm := genSine(SampleRate48k, 440, 0.3, FrameSamples20m*2+FrameSamples20m/2)
	if err := pacer.WriteSentence(context.Background(), 0, "你好", pcm); err != nil {
		t.Fatalf("WriteSentence: %v", err)
	}
	if err := pacer.FinishSentence(context.Background(), 0, "你好"); err != nil {
		t.Fatalf("FinishSentence: %v", err)
	}

	mu.Lock()
	gotFrames := len(frames)
	elapsed := timestamps[len(timestamps)-1].Sub(timestamps[0])
	mu.Unlock()
	if gotFrames != 3 {
		t.Fatalf("frames emitted = %d, want 3", gotFrames)
	}
	if elapsed < 8*time.Millisecond {
		t.Fatalf("expected paced emission >= 8ms, got %v", elapsed)
	}

	prog := pacer.Progress()
	if len(prog) != 1 || prog[0].SentenceIndex != 0 || !prog[0].Completed || prog[0].FramesSent != 3 {
		t.Fatalf("unexpected progress: %+v", prog)
	}

	// Verify Flush drops buffered partial tail
	partial := genSine(SampleRate48k, 440, 0.3, FrameSamples20m/2)
	if err := pacer.WriteSentence(context.Background(), 1, "第二句", partial); err != nil {
		t.Fatalf("WriteSentence partial: %v", err)
	}
	pacer.Flush()
	if err := pacer.FinishSentence(context.Background(), 1, "第二句"); err != nil {
		t.Fatalf("FinishSentence after flush: %v", err)
	}
	mu.Lock()
	afterFlush := len(frames)
	mu.Unlock()
	if afterFlush != 3 {
		t.Fatalf("expected no frame emitted after Flush, got total %d", afterFlush)
	}

	// Verify canceled context aborts immediately
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pacer.WriteSentence(cctx, 2, "canceled", genSine(SampleRate48k, 440, 0.3, FrameSamples20m)); err == nil {
		t.Fatal("expected canceled error, got nil")
	}
}
