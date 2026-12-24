// Package opus provides a minimal cgo wrapper around libopus for 48kHz mono VoIP audio.
package opus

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

type Encoder struct {
	enc        *C.OpusEncoder
	sampleRate int
	channels   int
}

func NewEncoder(sampleRate, channels int) (*Encoder, error) {
	var cerr C.int
	enc := C.opus_encoder_create(C.opus_int32(sampleRate), C.int(channels), C.OPUS_APPLICATION_VOIP, &cerr)
	if cerr != C.OPUS_OK || enc == nil {
		return nil, fmt.Errorf("opus_encoder_create failed: %s (%d)", C.GoString(C.opus_strerror(cerr)), int(cerr))
	}
	return &Encoder{enc: enc, sampleRate: sampleRate, channels: channels}, nil
}

func (e *Encoder) Encode(pcm []int16, dst []byte) (int, error) {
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

func (e *Encoder) Close() {
	if e != nil && e.enc != nil {
		C.opus_encoder_destroy(e.enc)
		e.enc = nil
	}
}

type Decoder struct {
	dec        *C.OpusDecoder
	sampleRate int
	channels   int
}

func NewDecoder(sampleRate, channels int) (*Decoder, error) {
	var cerr C.int
	dec := C.opus_decoder_create(C.opus_int32(sampleRate), C.int(channels), &cerr)
	if cerr != C.OPUS_OK || dec == nil {
		return nil, fmt.Errorf("opus_decoder_create failed: %s (%d)", C.GoString(C.opus_strerror(cerr)), int(cerr))
	}
	return &Decoder{dec: dec, sampleRate: sampleRate, channels: channels}, nil
}

func (d *Decoder) Decode(packet []byte, dst []int16) (int, error) {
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

func (d *Decoder) Close() {
	if d != nil && d.dec != nil {
		C.opus_decoder_destroy(d.dec)
		d.dec = nil
	}
}
