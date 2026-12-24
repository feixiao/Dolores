// Package audio provides audio codec, resampling, VAD, pacing, and platform audio device adapters.
package audio

/*
#cgo pkg-config: opus
#include <opus.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

const (
	SampleRate48k   = 48000
	ChannelsMono    = 1
	FrameSamples20m = 960 // 20ms @ 48kHz mono
)

type OpusEncoder struct {
	enc        *C.OpusEncoder
	sampleRate int
	channels   int
}

func NewOpusEncoder(sampleRate, channels int) (*OpusEncoder, error) {
	var cerr C.int
	enc := C.opus_encoder_create(C.opus_int32(sampleRate), C.int(channels), C.OPUS_APPLICATION_VOIP, &cerr)
	if cerr != C.OPUS_OK || enc == nil {
		return nil, fmt.Errorf("opus_encoder_create failed: %s (%d)", C.GoString(C.opus_strerror(cerr)), int(cerr))
	}
	return &OpusEncoder{enc: enc, sampleRate: sampleRate, channels: channels}, nil
}

func (e *OpusEncoder) Encode(pcm []int16, dst []byte) (int, error) {
	if e == nil || e.enc == nil {
		return 0, errors.New("opus encoder closed")
	}
	if len(pcm) == 0 || len(dst) == 0 {
		return 0, errors.New("empty pcm or dst buffer")
	}
	frameSize := len(pcm) / e.channels
	n := C.opus_encode(
		e.enc,
		(*C.opus_int16)(unsafe.Pointer(&pcm[0])),
		C.int(frameSize),
		(*C.uchar)(unsafe.Pointer(&dst[0])),
		C.opus_int32(len(dst)),
	)
	if n < 0 {
		return 0, fmt.Errorf("opus_encode failed: %s (%d)", C.GoString(C.opus_strerror(C.int(n))), int(n))
	}
	return int(n), nil
}

func (e *OpusEncoder) Close() {
	if e != nil && e.enc != nil {
		C.opus_encoder_destroy(e.enc)
		e.enc = nil
	}
}

type OpusDecoder struct {
	dec        *C.OpusDecoder
	sampleRate int
	channels   int
}

func NewOpusDecoder(sampleRate, channels int) (*OpusDecoder, error) {
	var cerr C.int
	dec := C.opus_decoder_create(C.opus_int32(sampleRate), C.int(channels), &cerr)
	if cerr != C.OPUS_OK || dec == nil {
		return nil, fmt.Errorf("opus_decoder_create failed: %s (%d)", C.GoString(C.opus_strerror(cerr)), int(cerr))
	}
	return &OpusDecoder{dec: dec, sampleRate: sampleRate, channels: channels}, nil
}

func (d *OpusDecoder) Decode(packet []byte, dst []int16) (int, error) {
	if d == nil || d.dec == nil {
		return 0, errors.New("opus decoder closed")
	}
	if len(dst) == 0 {
		return 0, errors.New("empty dst buffer")
	}
	frameSize := len(dst) / d.channels
	var pktPtr *C.uchar
	var pktLen C.opus_int32
	if len(packet) > 0 {
		pktPtr = (*C.uchar)(unsafe.Pointer(&packet[0]))
		pktLen = C.opus_int32(len(packet))
	}
	n := C.opus_decode(
		d.dec,
		pktPtr,
		pktLen,
		(*C.opus_int16)(unsafe.Pointer(&dst[0])),
		C.int(frameSize),
		0,
	)
	if n < 0 {
		return 0, fmt.Errorf("opus_decode failed: %s (%d)", C.GoString(C.opus_strerror(C.int(n))), int(n))
	}
	return int(n) * d.channels, nil
}

func (d *OpusDecoder) Close() {
	if d != nil && d.dec != nil {
		C.opus_decoder_destroy(d.dec)
		d.dec = nil
	}
}
