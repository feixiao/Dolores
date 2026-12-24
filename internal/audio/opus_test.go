package audio

import (
	"math"
	"testing"
)

func TestOpusRoundTrip(t *testing.T) {
	enc, err := NewOpusEncoder(SampleRate48k, ChannelsMono)
	if err != nil {
		t.Fatalf("NewOpusEncoder: %v", err)
	}
	defer enc.Close()

	dec, err := NewOpusDecoder(SampleRate48k, ChannelsMono)
	if err != nil {
		t.Fatalf("NewOpusDecoder: %v", err)
	}
	defer dec.Close()

	pcmIn := make([]int16, FrameSamples20m)
	for i := range FrameSamples20m {
		pcmIn[i] = int16(0.4 * 32767.0 * math.Sin(2*math.Pi*440*float64(i)/SampleRate48k))
	}

	pkt := make([]byte, 4000)
	nBytes, err := enc.Encode(pcmIn, pkt)
	if err != nil || nBytes <= 0 {
		t.Fatalf("Encode = %d, err=%v", nBytes, err)
	}

	pcmOut := make([]int16, FrameSamples20m*2)
	nSamples, err := dec.Decode(pkt[:nBytes], pcmOut)
	if err != nil || nSamples != FrameSamples20m {
		t.Fatalf("Decode = %d, err=%v", nSamples, err)
	}
}
