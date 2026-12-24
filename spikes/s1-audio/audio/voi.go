//go:build darwin

// Package audio wraps macOS VoiceProcessingIO AudioUnit via cgo for full-duplex
// 48kHz mono capture + playback with system-level AEC, NS, and AGC.
package audio

/*
#cgo LDFLAGS: -framework AudioToolbox -framework CoreAudio -framework CoreFoundation
#include "vpio.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

type Device struct {
	ID             uint32
	Name           string
	InputChannels  int
	OutputChannels int
	IsDefaultIn    bool
	IsDefaultOut   bool
}

type Stats struct {
	InputCallbacks    uint64
	OutputCallbacks   uint64
	CaptureFrames     uint64
	PlaybackFrames    uint64
	CaptureDrops      uint64
	PlaybackUnderruns uint64
	LastInputErr      int32
}

func ListDevices() ([]Device, error) {
	const maxDevs = 64
	var buf [maxDevs]C.vpio_device_info
	var cerr C.int32_t
	n := int(C.vpio_list_devices(&buf[0], maxDevs, &cerr))
	if n < 0 {
		return nil, fmt.Errorf("vpio_list_devices failed: OSStatus=%d", int32(cerr))
	}
	res := make([]Device, 0, n)
	for i := 0; i < n; i++ {
		d := buf[i]
		res = append(res, Device{
			ID:             uint32(d.id),
			Name:           C.GoString(&d.name[0]),
			InputChannels:  int(d.input_channels),
			OutputChannels: int(d.output_channels),
			IsDefaultIn:    d.is_default_in != 0,
			IsDefaultOut:   d.is_default_out != 0,
		})
	}
	return res, nil
}

type VoiceProcessingIO struct {
	ctx *C.vpio_ctx
}

type Config struct {
	SampleRate     int
	Channels       int
	InputDeviceID  uint32 // 0 = system default
	OutputDeviceID uint32 // 0 = system default
}

func NewVoiceProcessingIO(cfg Config) (*VoiceProcessingIO, error) {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = 48000
	}
	if cfg.Channels <= 0 {
		cfg.Channels = 1
	}
	var cerr C.int32_t
	ctx := C.vpio_create(
		C.int(cfg.SampleRate),
		C.int(cfg.Channels),
		C.uint32_t(cfg.InputDeviceID),
		C.uint32_t(cfg.OutputDeviceID),
		&cerr,
	)
	if ctx == nil {
		return nil, fmt.Errorf("vpio_create failed: OSStatus=%d (%s)", int32(cerr), fourCC(int32(cerr)))
	}
	return &VoiceProcessingIO{ctx: ctx}, nil
}

func (v *VoiceProcessingIO) Start() error {
	if v == nil || v.ctx == nil {
		return errors.New("vpio closed")
	}
	if err := int32(C.vpio_start(v.ctx)); err != 0 {
		return fmt.Errorf("AudioOutputUnitStart failed: OSStatus=%d (%s)", err, fourCC(err))
	}
	return nil
}

func (v *VoiceProcessingIO) Stop() error {
	if v == nil || v.ctx == nil {
		return errors.New("vpio closed")
	}
	if err := int32(C.vpio_stop(v.ctx)); err != 0 {
		return fmt.Errorf("AudioOutputUnitStop failed: OSStatus=%d (%s)", err, fourCC(err))
	}
	return nil
}

func (v *VoiceProcessingIO) Close() error {
	if v == nil || v.ctx == nil {
		return nil
	}
	C.vpio_destroy(v.ctx)
	v.ctx = nil
	return nil
}

func (v *VoiceProcessingIO) SetBypass(bypass bool) error {
	if v == nil || v.ctx == nil {
		return errors.New("vpio closed")
	}
	b := 0
	if bypass {
		b = 1
	}
	if err := int32(C.vpio_set_bypass(v.ctx, C.int(b))); err != 0 {
		return fmt.Errorf("vpio_set_bypass failed: OSStatus=%d", err)
	}
	return nil
}

func (v *VoiceProcessingIO) SetAGC(enable bool) error {
	if v == nil || v.ctx == nil {
		return errors.New("vpio closed")
	}
	b := 0
	if enable {
		b = 1
	}
	if err := int32(C.vpio_set_agc(v.ctx, C.int(b))); err != 0 {
		return fmt.Errorf("vpio_set_agc failed: OSStatus=%d", err)
	}
	return nil
}

func (v *VoiceProcessingIO) ReadCapture(dst []int16) int {
	if v == nil || v.ctx == nil || len(dst) == 0 {
		return 0
	}
	return int(C.vpio_read_capture(v.ctx, (*C.int16_t)(unsafe.Pointer(&dst[0])), C.int(len(dst))))
}

func (v *VoiceProcessingIO) WritePlayback(src []int16) int {
	if v == nil || v.ctx == nil || len(src) == 0 {
		return 0
	}
	return int(C.vpio_write_playback(v.ctx, (*C.int16_t)(unsafe.Pointer(&src[0])), C.int(len(src))))
}

func (v *VoiceProcessingIO) FlushPlayback() {
	if v == nil || v.ctx == nil {
		return
	}
	C.vpio_flush_playback(v.ctx)
}

func (v *VoiceProcessingIO) PlaybackQueued() int {
	if v == nil || v.ctx == nil {
		return 0
	}
	return int(C.vpio_playback_queued(v.ctx))
}

func (v *VoiceProcessingIO) Stats() Stats {
	if v == nil || v.ctx == nil {
		return Stats{}
	}
	var s C.vpio_stats
	C.vpio_get_stats(v.ctx, &s)
	return Stats{
		InputCallbacks:    uint64(s.input_callbacks),
		OutputCallbacks:   uint64(s.output_callbacks),
		CaptureFrames:     uint64(s.capture_frames),
		PlaybackFrames:    uint64(s.playback_frames),
		CaptureDrops:      uint64(s.capture_drops),
		PlaybackUnderruns: uint64(s.playback_underruns),
		LastInputErr:      int32(s.last_input_err),
	}
}

func fourCC(code int32) string {
	b := [4]byte{
		byte(code >> 24),
		byte(code >> 16),
		byte(code >> 8),
		byte(code),
	}
	for _, c := range b {
		if c < 32 || c > 126 {
			return fmt.Sprintf("0x%x", uint32(code))
		}
	}
	return string(b[:])
}
