package audio

import (
	"errors"
	"fmt"
	"math"

	webrtcvad "github.com/maxhawkins/go-webrtcvad"
)

const (
	SampleRate16k        = 16000
	FrameSamples16k20ms  = 320 // 20ms @ 16kHz mono
	VADModeListening     = 2
	VADModeBargeIn       = 3
)

// VAD detects speech activity in fixed-duration mono int16 PCM frames (10/20/30ms at 8/16/32/48kHz).
type VAD interface {
	Process(sampleRate int, pcm []int16) (bool, error)
	SetMode(mode int) error
	Close()
}

// WebRTCVAD wraps go-webrtcvad with an optional RMS energy gate (used during playback barge-in).
type WebRTCVAD struct {
	vad    *webrtcvad.VAD
	minRMS float64
	buf    []byte
}

func NewWebRTCVAD(mode int, minRMS float64) (*WebRTCVAD, error) {
	v, err := webrtcvad.New()
	if err != nil {
		return nil, fmt.Errorf("create webrtcvad: %w", err)
	}
	if err := v.SetMode(mode); err != nil {
		return nil, fmt.Errorf("set webrtcvad mode %d: %w", mode, err)
	}
	return &WebRTCVAD{
		vad:    v,
		minRMS: minRMS,
		buf:    make([]byte, FrameSamples16k20ms*2),
	}, nil
}

func (w *WebRTCVAD) SetMode(mode int) error {
	if w == nil || w.vad == nil {
		return errors.New("webrtcvad closed")
	}
	return w.vad.SetMode(mode)
}

func (w *WebRTCVAD) SetMinRMS(minRMS float64) {
	if w != nil {
		w.minRMS = minRMS
	}
}

func (w *WebRTCVAD) Process(sampleRate int, pcm []int16) (bool, error) {
	if w == nil || w.vad == nil {
		return false, errors.New("webrtcvad closed")
	}
	if len(pcm) == 0 {
		return false, errors.New("empty pcm frame")
	}
	if w.minRMS > 0 && FrameRMS(pcm) < w.minRMS {
		return false, nil
	}
	w.buf = Int16LEToBytes(pcm, w.buf)
	return w.vad.Process(sampleRate, w.buf)
}

func (w *WebRTCVAD) Close() {
	if w != nil {
		w.vad = nil
	}
}

// EnergyVAD is a deterministic pure-Go RMS threshold VAD (useful for tests or fallback).
type EnergyVAD struct {
	threshold float64
}

func NewEnergyVAD(threshold float64) *EnergyVAD {
	if threshold <= 0 {
		threshold = 0.015
	}
	return &EnergyVAD{threshold: threshold}
}

func (e *EnergyVAD) Process(_ int, pcm []int16) (bool, error) {
	if len(pcm) == 0 {
		return false, errors.New("empty pcm frame")
	}
	return FrameRMS(pcm) >= e.threshold, nil
}

func (e *EnergyVAD) SetMode(mode int) error {
	switch mode {
	case 0:
		e.threshold = 0.008
	case 1:
		e.threshold = 0.012
	case 2:
		e.threshold = 0.018
	case 3:
		e.threshold = 0.030
	default:
		return fmt.Errorf("invalid vad mode %d", mode)
	}
	return nil
}

func (e *EnergyVAD) Close() {}

// FrameRMS returns the normalized root-mean-square amplitude in [0, 1].
func FrameRMS(pcm []int16) float64 {
	if len(pcm) == 0 {
		return 0
	}
	var sum float64
	for _, s := range pcm {
		v := float64(s) / 32768.0
		sum += v * v
	}
	return math.Sqrt(sum / float64(len(pcm)))
}
