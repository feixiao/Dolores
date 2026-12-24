// Package resample benchmarks libsoxr (cgo), libsamplerate (cgo), and a pure-Go
// windowed-sinc resampler for uplink (48k->16k) and downlink (24k/16k->48k) voice audio.
package resample

/*
#cgo pkg-config: soxr samplerate
#include <soxr.h>
#include <samplerate.h>

static int src_process_slice(SRC_STATE *st, const float *in, long in_len, float *out, long out_cap, double ratio, long *out_gen) {
    SRC_DATA data;
    data.data_in = in;
    data.input_frames = in_len;
    data.data_out = out;
    data.output_frames = out_cap;
    data.src_ratio = ratio;
    data.end_of_input = 0;
    int err = src_process(st, &data);
    if (out_gen) *out_gen = data.output_frames_gen;
    return err;
}
*/
import "C"

import (
	"errors"
	"fmt"
	"math"
	"unsafe"
)

type Resampler interface {
	Process(in []int16) ([]int16, error)
	Close()
}

// --- 1. libsoxr ---

type Soxr struct {
	s       C.soxr_t
	inRate  int
	outRate int
}

func NewSoxr(inRate, outRate int, quality uint64) (*Soxr, error) {
	ioSpec := C.soxr_io_spec(C.SOXR_INT16_I, C.SOXR_INT16_I)
	qSpec := C.soxr_quality_spec(C.ulong(quality), 0)
	var errPtr C.soxr_error_t
	s := C.soxr_create(C.double(inRate), C.double(outRate), 1, &errPtr, &ioSpec, &qSpec, nil)
	if errPtr != nil || s == nil {
		msg := "unknown"
		if errPtr != nil {
			msg = C.GoString(errPtr)
		}
		return nil, fmt.Errorf("soxr_create: %s", msg)
	}
	return &Soxr{s: s, inRate: inRate, outRate: outRate}, nil
}

const (
	SoxrLQ uint64 = C.SOXR_LQ
	SoxrMQ uint64 = C.SOXR_MQ
	SoxrHQ uint64 = C.SOXR_HQ
)

func (r *Soxr) Process(in []int16) ([]int16, error) {
	if r.s == nil {
		return nil, errors.New("soxr closed")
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

func (r *Soxr) Close() {
	if r.s != nil {
		C.soxr_delete(r.s)
		r.s = nil
	}
}

// --- 2. libsamplerate ---

type SRC struct {
	state   *C.SRC_STATE
	ratio   float64
	inRate  int
	outRate int
	inF     []float32
	outF    []float32
}

const (
	SRCLinear      = C.SRC_LINEAR
	SRCSincFastest = C.SRC_SINC_FASTEST
	SRCSincMedium  = C.SRC_SINC_MEDIUM_QUALITY
)

func NewSRC(inRate, outRate, converter int) (*SRC, error) {
	var cerr C.int
	st := C.src_new(C.int(converter), 1, &cerr)
	if st == nil || cerr != 0 {
		return nil, fmt.Errorf("src_new: %s", C.GoString(C.src_strerror(cerr)))
	}
	return &SRC{
		state:   st,
		ratio:   float64(outRate) / float64(inRate),
		inRate:  inRate,
		outRate: outRate,
	}, nil
}

func (r *SRC) Process(in []int16) ([]int16, error) {
	if r.state == nil {
		return nil, errors.New("src closed")
	}
	if len(in) == 0 {
		return nil, nil
	}
	if cap(r.inF) < len(in) {
		r.inF = make([]float32, len(in))
	} else {
		r.inF = r.inF[:len(in)]
	}
	for i, s := range in {
		r.inF[i] = float32(s) / 32768.0
	}
	outCap := int(math.Ceil(float64(len(in))*r.ratio)) + 32
	if cap(r.outF) < outCap {
		r.outF = make([]float32, outCap)
	} else {
		r.outF = r.outF[:outCap]
	}

	var outGen C.long
	if cerr := C.src_process_slice(
		r.state,
		(*C.float)(unsafe.Pointer(&r.inF[0])), C.long(len(in)),
		(*C.float)(unsafe.Pointer(&r.outF[0])), C.long(outCap),
		C.double(r.ratio),
		&outGen,
	); cerr != 0 {
		return nil, fmt.Errorf("src_process: %s", C.GoString(C.src_strerror(cerr)))
	}
	n := int(outGen)
	out := make([]int16, n)
	for i := range n {
		v := r.outF[i] * 32767.0
		if v > 32767 {
			v = 32767
		} else if v < -32768 {
			v = -32768
		}
		out[i] = int16(v)
	}
	return out, nil
}

func (r *SRC) Close() {
	if r.state != nil {
		C.src_delete(r.state)
		r.state = nil
	}
}

// --- 3. Pure-Go Windowed-Sinc FIR Resampler (zero cgo deps) ---

type PureGoSinc struct {
	inRate   int
	outRate  int
	step     float64
	cutoff   float64
	halfTaps int
	hist     []float64
	pos      float64
}

func NewPureGoSinc(inRate, outRate, halfTaps int) *PureGoSinc {
	if halfTaps <= 0 {
		halfTaps = 12
	}
	step := float64(inRate) / float64(outRate)
	cutoff := 0.92
	if step > 1.0 {
		cutoff = 0.92 / step
	}
	return &PureGoSinc{
		inRate:   inRate,
		outRate:  outRate,
		step:     step,
		cutoff:   cutoff,
		halfTaps: halfTaps,
		hist:     make([]float64, 2*halfTaps),
		pos:      float64(halfTaps),
	}
}

func (r *PureGoSinc) Process(in []int16) ([]int16, error) {
	if len(in) == 0 {
		return nil, nil
	}
	buf := make([]float64, len(r.hist)+len(in))
	copy(buf, r.hist)
	for i, s := range in {
		buf[len(r.hist)+i] = float64(s)
	}

	limit := float64(len(buf) - r.halfTaps)
	estOut := int(math.Ceil((limit-r.pos)/r.step)) + 2
	if estOut < 0 {
		estOut = 0
	}
	out := make([]int16, 0, estOut)

	for r.pos < limit {
		center := int(math.Floor(r.pos))
		var acc, norm float64
		for k := -r.halfTaps + 1; k <= r.halfTaps; k++ {
			idx := center + k
			x := r.pos - float64(idx)
			// Hann-windowed sinc
			w := 0.5 * (1.0 + math.Cos(math.Pi*x/float64(r.halfTaps)))
			var s float64
			xc := math.Pi * r.cutoff * x
			if math.Abs(xc) < 1e-9 {
				s = r.cutoff
			} else {
				s = r.cutoff * math.Sin(xc) / xc
			}
			coeff := w * s
			acc += buf[idx] * coeff
			norm += coeff
		}
		if norm != 0 {
			acc /= norm
		}
		if acc > 32767 {
			acc = 32767
		} else if acc < -32768 {
			acc = -32768
		}
		out = append(out, int16(acc))
		r.pos += r.step
	}

	// Keep tail history
	keep := 2 * r.halfTaps
	shift := len(buf) - keep
	copy(r.hist, buf[shift:])
	r.pos -= float64(shift)
	return out, nil
}

func (r *PureGoSinc) Close() {}
