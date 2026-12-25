package audio

/*
#cgo pkg-config: soxr
#include <soxr.h>
*/
import "C"

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unsafe"
)

// Resampler converts mono 16-bit PCM from one sample rate to another.
type Resampler interface {
	Process(in []int16) ([]int16, error)
	Reset() error
	Close()
}

// SoxrResampler wraps libsoxr (SOXR_MQ by default) for low-latency int16 PCM resampling.
type SoxrResampler struct {
	s       C.soxr_t
	inRate  int
	outRate int
}

// NewSoxrResampler creates a mono int16 resampler from inRate to outRate.
// When inRate == outRate, it returns a zero-overhead passthrough resampler.
func NewSoxrResampler(inRate, outRate int) (Resampler, error) {
	if inRate <= 0 || outRate <= 0 {
		return nil, fmt.Errorf("invalid sample rates: in=%d out=%d", inRate, outRate)
	}
	if inRate == outRate {
		return &passthroughResampler{}, nil
	}
	ioSpec := C.soxr_io_spec(C.SOXR_INT16_I, C.SOXR_INT16_I)
	qSpec := C.soxr_quality_spec(C.SOXR_MQ, 0)
	var errPtr C.soxr_error_t
	s := C.soxr_create(C.double(inRate), C.double(outRate), 1, &errPtr, &ioSpec, &qSpec, nil)
	if errPtr != nil || s == nil {
		msg := "unknown"
		if errPtr != nil {
			msg = C.GoString(errPtr)
		}
		return nil, fmt.Errorf("soxr_create(%d->%d): %s", inRate, outRate, msg)
	}
	return &SoxrResampler{
		s:       s,
		inRate:  inRate,
		outRate: outRate,
	}, nil
}

func (r *SoxrResampler) Process(in []int16) ([]int16, error) {
	if r == nil || r.s == nil {
		return nil, errors.New("soxr resampler closed")
	}
	if len(in) == 0 {
		return nil, nil
	}
	outCap := int(math.Ceil(float64(len(in))*float64(r.outRate)/float64(r.inRate))) + 32
	out := make([]int16, outCap)
	var inDone, outDone C.size_t
	errPtr := C.soxr_process(
		r.s,
		C.soxr_in_t(unsafe.Pointer(&in[0])), C.size_t(len(in)), &inDone,
		C.soxr_out_t(unsafe.Pointer(&out[0])), C.size_t(outCap), &outDone,
	)
	if errPtr != nil {
		return nil, fmt.Errorf("soxr_process: %s", C.GoString(errPtr))
	}
	return out[:int(outDone)], nil
}

func (r *SoxrResampler) Reset() error {
	if r == nil || r.s == nil {
		return errors.New("soxr resampler closed")
	}
	if errPtr := C.soxr_clear(r.s); errPtr != nil {
		return fmt.Errorf("soxr_clear: %s", C.GoString(errPtr))
	}
	return nil
}

func (r *SoxrResampler) Close() {
	if r != nil && r.s != nil {
		C.soxr_delete(r.s)
		r.s = nil
	}
}

type passthroughResampler struct{}

func (p *passthroughResampler) Process(in []int16) ([]int16, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]int16, len(in))
	copy(out, in)
	return out, nil
}

func (p *passthroughResampler) Reset() error { return nil }
func (p *passthroughResampler) Close()       {}

// Int16LEToBytes encodes pcm samples into little-endian int16 bytes, reusing dst when large enough.
func Int16LEToBytes(pcm []int16, dst []byte) []byte {
	need := len(pcm) * 2
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	for i, s := range pcm {
		binary.LittleEndian.PutUint16(dst[i*2:], uint16(s))
	}
	return dst
}

// BytesToInt16LE decodes little-endian int16 PCM bytes into int16 samples.
// Any trailing odd byte is ignored by this helper; callers streaming chunks should carry it.
func BytesToInt16LE(raw []byte, dst []int16) []int16 {
	n := len(raw) / 2
	if cap(dst) < n {
		dst = make([]int16, n)
	} else {
		dst = dst[:n]
	}
	for i := range n {
		dst[i] = int16(binary.LittleEndian.Uint16(raw[i*2:]))
	}
	return dst
}

// Int16ToFloat32LE converts int16 PCM samples into normalized [-1.0, 1.0] float32 little-endian bytes
// (the wire format expected by sherpa-onnx online WebSocket servers).
func Int16ToFloat32LE(pcm []int16, dst []byte) []byte {
	need := len(pcm) * 4
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	for i, s := range pcm {
		f := float32(s) / 32768.0
		binary.LittleEndian.PutUint32(dst[i*4:], math.Float32bits(f))
	}
	return dst
}
