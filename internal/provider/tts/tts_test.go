package tts

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/provider/httpx"
)

func buildTestWAV(sampleRate, channels int, pcm []byte) []byte {
	dataSize := uint32(len(pcm))
	blockAlign := uint16(channels * 2)
	byteRate := uint32(sampleRate) * uint32(blockAlign)
	out := make([]byte, 44+len(pcm))
	copy(out[0:4], "RIFF")
	binary.LittleEndian.PutUint32(out[4:8], 36+dataSize)
	copy(out[8:12], "WAVE")
	copy(out[12:16], "fmt ")
	binary.LittleEndian.PutUint32(out[16:20], 16)
	binary.LittleEndian.PutUint16(out[20:22], 1)
	binary.LittleEndian.PutUint16(out[22:24], uint16(channels))
	binary.LittleEndian.PutUint32(out[24:28], uint32(sampleRate))
	binary.LittleEndian.PutUint32(out[28:32], byteRate)
	binary.LittleEndian.PutUint16(out[32:34], blockAlign)
	binary.LittleEndian.PutUint16(out[34:36], 16)
	copy(out[36:40], "data")
	binary.LittleEndian.PutUint32(out[40:44], dataSize)
	copy(out[44:], pcm)
	return out
}

func TestHTTPClientChunkedPCMAndCancel(t *testing.T) {
	var serverCancels atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		flusher, _ := w.(http.Flusher)

		// Send 6 chunks of odd/even byte lengths to exercise alignment carry logic
		sizes := []int{501, 459, 960, 960, 960, 960}
		for _, sz := range sizes {
			select {
			case <-r.Context().Done():
				serverCancels.Add(1)
				return
			case <-time.After(10 * time.Millisecond):
			}
			chunk := make([]byte, sz)
			for i := range chunk {
				chunk[i] = 0x2A
			}
			_, _ = w.Write(chunk)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	client, err := New(Config{
		Provider:   "custom-chunked",
		Endpoint:   srv.URL,
		SampleRate: 24000,
		Format:     "pcm",
	})
	if err != nil {
		t.Fatalf("tts.New: %v", err)
	}

	var totalBytes int
	var chunkCount int
	meta, err := client.SynthesizeStream(context.Background(), &SynthesizeOptions{Text: "你好世界"}, func(pcm []byte, m AudioMeta) error {
		if len(pcm)%2 != 0 {
			t.Errorf("unaligned PCM chunk size %d", len(pcm))
		}
		if m.SampleRate != 24000 {
			t.Errorf("meta sampleRate=%d, want 24000", m.SampleRate)
		}
		totalBytes += len(pcm)
		chunkCount++
		return nil
	})
	if err != nil {
		t.Fatalf("SynthesizeStream: %v", err)
	}
	if totalBytes != 501+459+960*4 {
		t.Fatalf("totalBytes=%d, want %d", totalBytes, 501+459+960*4)
	}
	if chunkCount < 2 {
		t.Fatalf("expected streaming chunks >= 2, got %d", chunkCount)
	}
	if meta.SampleRate != 24000 || meta.Channels != 1 {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	// Mid-stream cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gotChunks := 0
	_, err = client.SynthesizeStream(ctx, &SynthesizeOptions{Text: "cancel me"}, func(pcm []byte, _ AudioMeta) error {
		gotChunks++
		if gotChunks == 2 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, httpx.ErrCanceled) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation error, got %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if serverCancels.Load() < 1 {
		t.Fatal("expected server to observe client cancellation")
	}
}

func TestHTTPClientWAVHeaderStrippingAndLimits(t *testing.T) {
	rawPCM := make([]byte, 1600)
	for i := 0; i < len(rawPCM); i += 2 {
		binary.LittleEndian.PutUint16(rawPCM[i:], uint16(i))
	}
	wav := buildTestWAV(22050, 1, rawPCM)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/wav":
			w.Header().Set("Content-Type", "audio/wav")
			// Write in small pieces spanning the 44-byte header boundary
			_, _ = w.Write(wav[:16])
			_, _ = w.Write(wav[16:60])
			_, _ = w.Write(wav[60:])
		case "/big":
			w.Header().Set("Content-Type", "audio/pcm")
			_, _ = w.Write(make([]byte, 8192))
		case "/err":
			http.Error(w, "tts failed", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	// WAV auto-strip & sample rate detection
	wavClient, err := New(Config{
		Provider:   "custom-chunked",
		Endpoint:   srv.URL + "/wav",
		SampleRate: 24000,
		Format:     "wav",
	})
	if err != nil {
		t.Fatalf("tts.New: %v", err)
	}
	res, err := wavClient.Synthesize(context.Background(), &SynthesizeOptions{Text: "wav test"})
	if err != nil {
		t.Fatalf("Synthesize wav: %v", err)
	}
	if res.SampleRate != 22050 {
		t.Fatalf("detected sampleRate=%d, want 22050", res.SampleRate)
	}
	if len(res.Data) != len(rawPCM) {
		t.Fatalf("stripped pcm len=%d, want %d", len(res.Data), len(rawPCM))
	}

	// MaxResponseBytes exceeded
	limitClient, err := New(Config{
		Provider:         "custom-chunked",
		Endpoint:         srv.URL + "/big",
		MaxResponseBytes: 1024,
	})
	if err != nil {
		t.Fatalf("tts.New: %v", err)
	}
	_, err = limitClient.Synthesize(context.Background(), &SynthesizeOptions{Text: "too big"})
	if !errors.Is(err, httpx.ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}

	// 500 error -> retryable ErrProviderUnavailable
	errClient, err := New(Config{
		Provider: "custom-chunked",
		Endpoint: srv.URL + "/err",
	})
	if err != nil {
		t.Fatalf("tts.New: %v", err)
	}
	_, err = errClient.Synthesize(context.Background(), &SynthesizeOptions{Text: "boom"})
	if !errors.Is(err, httpx.ErrProviderUnavailable) || !httpx.IsRetryable(err) {
		t.Fatalf("expected retryable ErrProviderUnavailable, got %v", err)
	}
}
