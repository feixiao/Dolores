// S3 spike: Benchmark server-side cgo dependencies:
//  1. libopus 48kHz mono 20ms encode/decode latency, bitrate, CPU @ 20 streams
//  2. Resamplers: libsoxr (MQ) vs libsamplerate (SINC_FASTEST) vs pure-Go windowed-sinc
//     for 48k->16k (uplink) and 24k->48k (downlink) + stopband alias rejection
//  3. WebRTC VAD (go-webrtcvad, modes 0..3) vs energy-threshold VAD across silence,
//     room noise, stationary HVAC noise, voiced speech, and noisy speech
package main

import (
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"sort"
	"time"

	webrtcvad "github.com/maxhawkins/go-webrtcvad"

	"github.com/yourname/dolores/spikes/s3-codec/opus"
	"github.com/yourname/dolores/spikes/s3-codec/resample"
)

func main() {
	fmt.Println("=== S3.1 libopus 48kHz mono 20ms (1000 frames = 20s) ===")
	benchOpus()

	fmt.Println("\n=== S3.2 Resamplers: 48kHz -> 16kHz (uplink) & 24kHz -> 48kHz (downlink) ===")
	benchResamplers()

	fmt.Println("\n=== S3.3 VAD: WebRTC VAD (modes 0-3) vs Energy VAD (16kHz 20ms) ===")
	benchVAD()
}

func benchOpus() {
	enc, err := opus.NewEncoder(48000, 1)
	if err != nil {
		log.Fatalf("opus enc: %v", err)
	}
	defer enc.Close()
	dec, err := opus.NewDecoder(48000, 1)
	if err != nil {
		log.Fatalf("opus dec: %v", err)
	}
	defer dec.Close()

	const frames = 1000
	const frameSamples = 960
	pcmIn := make([]int16, frameSamples)
	pcmOut := make([]int16, frameSamples)
	pktBuf := make([]byte, 4000)

	encDurs := make([]time.Duration, 0, frames)
	decDurs := make([]time.Duration, 0, frames)
	var totalBytes int
	var phase float64

	for range frames {
		for i := range frameSamples {
			val := 0.3 * (0.6*math.Sin(2*math.Pi*320*phase) + 0.4*math.Sin(2*math.Pi*1100*phase))
			pcmIn[i] = int16(val * 32767)
			phase += 1.0 / 48000.0
		}
		t0 := time.Now()
		n, err := enc.Encode(pcmIn, pktBuf)
		encDurs = append(encDurs, time.Since(t0))
		if err != nil {
			log.Fatalf("encode: %v", err)
		}
		totalBytes += n

		t1 := time.Now()
		_, err = dec.Decode(pktBuf[:n], pcmOut)
		decDurs = append(decDurs, time.Since(t1))
		if err != nil {
			log.Fatalf("decode: %v", err)
		}
	}

	encAvg, encP99 := stats(encDurs)
	decAvg, decP99 := stats(decDurs)
	avgPkt := float64(totalBytes) / float64(frames)
	kbps := avgPkt * 8.0 * 50.0 / 1000.0
	cpu20 := float64((encAvg+decAvg)*20) / float64(20*time.Millisecond) * 100.0

	fmt.Printf("  encode : avg=%v  p99=%v\n", encAvg, encP99)
	fmt.Printf("  decode : avg=%v  p99=%v\n", decAvg, decP99)
	fmt.Printf("  packet : avg=%.1f bytes (%.1f kbps)\n", avgPkt, kbps)
	fmt.Printf("  20x duplex CPU (single core equiv): %.2f%%\n", cpu20)
}

func benchResamplers() {
	type candidate struct {
		name  string
		makeU func() (resample.Resampler, error)
		makeD func() (resample.Resampler, error)
	}
	cands := []candidate{
		{
			name:  "libsoxr (SOXR_MQ)",
			makeU: func() (resample.Resampler, error) { return resample.NewSoxr(48000, 16000, resample.SoxrMQ) },
			makeD: func() (resample.Resampler, error) { return resample.NewSoxr(24000, 48000, resample.SoxrMQ) },
		},
		{
			name:  "libsamplerate (SINC_FASTEST)",
			makeU: func() (resample.Resampler, error) { return resample.NewSRC(48000, 16000, resample.SRCSincFastest) },
			makeD: func() (resample.Resampler, error) { return resample.NewSRC(24000, 48000, resample.SRCSincFastest) },
		},
		{
			name:  "pure-Go sinc (12-tap)",
			makeU: func() (resample.Resampler, error) { return resample.NewPureGoSinc(48000, 16000, 12), nil },
			makeD: func() (resample.Resampler, error) { return resample.NewPureGoSinc(24000, 48000, 12), nil },
		},
	}

	const frames = 500
	for _, c := range cands {
		ru, err := c.makeU()
		if err != nil {
			log.Fatalf("%s uplink: %v", c.name, err)
		}
		rd, err := c.makeD()
		if err != nil {
			log.Fatalf("%s downlink: %v", c.name, err)
		}

		// Uplink 48k -> 16k (960 -> 320)
		in48 := make([]int16, 960)
		var ph float64
		uDurs := make([]time.Duration, 0, frames)
		var passRMS float64
		for f := range frames {
			for i := range 960 {
				in48[i] = int16(0.35 * 32767 * math.Sin(2*math.Pi*1000*ph))
				ph += 1.0 / 48000.0
			}
			t0 := time.Now()
			out16, err := ru.Process(in48)
			uDurs = append(uDurs, time.Since(t0))
			if err != nil {
				log.Fatalf("%s u process: %v", c.name, err)
			}
			if f == frames-1 {
				passRMS = rms(out16)
			}
		}

		// Aliasing rejection test: 12kHz tone at 48kHz -> 16kHz (should be heavily attenuated!)
		ruAlias, _ := c.makeU()
		var phA float64
		var aliasOut []int16
		for range 20 {
			for i := range 960 {
				in48[i] = int16(0.35 * 32767 * math.Sin(2*math.Pi*12000*phA))
				phA += 1.0 / 48000.0
			}
			aliasOut, _ = ruAlias.Process(in48)
		}
		ruAlias.Close()
		aliasRejDB := 20 * math.Log10((passRMS+1e-9)/(rms(aliasOut)+1e-9))

		// Downlink 24k -> 48k (480 -> 960)
		in24 := make([]int16, 480)
		var ph2 float64
		dDurs := make([]time.Duration, 0, frames)
		for range frames {
			for i := range 480 {
				in24[i] = int16(0.35 * 32767 * math.Sin(2*math.Pi*800*ph2))
				ph2 += 1.0 / 24000.0
			}
			t0 := time.Now()
			_, err := rd.Process(in24)
			dDurs = append(dDurs, time.Since(t0))
			if err != nil {
				log.Fatalf("%s d process: %v", c.name, err)
			}
		}

		ru.Close()
		rd.Close()

		uAvg, _ := stats(uDurs)
		dAvg, _ := stats(dDurs)
		cpu20 := float64((uAvg+dAvg)*20) / float64(20*time.Millisecond) * 100.0
		fmt.Printf("  %-28s up=%-9v down=%-9v alias_rej=%5.1f dB  20x_CPU=%5.2f%%\n",
			c.name, uAvg, dAvg, aliasRejDB, cpu20)
	}
}

func benchVAD() {
	const sr = 16000
	const frameSamples = 320 // 20ms @ 16kHz
	const numFrames = 200    // 4s per profile

	rng := rand.New(rand.NewPCG(42, 99))

	makeFrames := func(gen func(t float64, idx int) float64) [][]byte {
		frames := make([][]byte, numFrames)
		var lp float64
		_ = lp
		for f := range numFrames {
			buf := make([]byte, frameSamples*2)
			for i := range frameSamples {
				idx := f*frameSamples + i
				t := float64(idx) / float64(sr)
				s := gen(t, idx)
				if s > 1 {
					s = 1
				} else if s < -1 {
					s = -1
				}
				binary.LittleEndian.PutUint16(buf[i*2:], uint16(int16(s*32767)))
			}
			frames[f] = buf
		}
		return frames
	}

	// Stationary low-pass fan noise generator
	var fanState float64
	fanNoise := func(amp float64) float64 {
		w := rng.NormFloat64()
		fanState = 0.85*fanState + 0.15*w
		return amp * fanState
	}

	speechSample := func(t float64) float64 {
		// Syllable-modulated voiced speech with fundamental 140Hz + formants
		env := 0.5 + 0.5*math.Sin(2*math.Pi*3.5*t)
		f0 := 140.0 + 25.0*math.Sin(2*math.Pi*1.3*t)
		sig := 0.5*math.Sin(2*math.Pi*f0*t) +
			0.35*math.Sin(2*math.Pi*3*f0*t) +
			0.25*math.Sin(2*math.Pi*6*f0*t) +
			0.15*math.Sin(2*math.Pi*11*f0*t)
		return 0.25 * env * sig
	}

	profiles := []struct {
		name     string
		expected bool
		frames   [][]byte
	}{
		{"silence", false, makeFrames(func(t float64, _ int) float64 { return 0 })},
		{"room_noise_-50dB", false, makeFrames(func(t float64, _ int) float64 { return 0.003 * rng.NormFloat64() })},
		{"hvac_noise_-32dB", false, makeFrames(func(t float64, _ int) float64 { return fanNoise(0.05) })},
		{"clean_speech", true, makeFrames(func(t float64, _ int) float64 { return speechSample(t) })},
		{"noisy_speech", true, makeFrames(func(t float64, _ int) float64 { return speechSample(t) + fanNoise(0.03) })},
	}

	for mode := range 4 {
		v, err := webrtcvad.New()
		if err != nil {
			log.Fatalf("webrtcvad: %v", err)
		}
		_ = v.SetMode(mode)

		var durs []time.Duration
		fmt.Printf("  WebRTC VAD mode=%d:", mode)
		for _, p := range profiles {
			hits := 0
			for _, fr := range p.frames {
				t0 := time.Now()
				active, err := v.Process(sr, fr)
				durs = append(durs, time.Since(t0))
				if err != nil {
					log.Fatalf("vad process: %v", err)
				}
				if active {
					hits++
				}
			}
			pct := float64(hits) / float64(len(p.frames)) * 100
			fmt.Printf("  %s=%5.1f%%", p.name, pct)
		}
		avg, p99 := stats(durs)
		cpu20 := float64(avg*20) / float64(20*time.Millisecond) * 100.0
		fmt.Printf("  | avg=%v p99=%v 20x_CPU=%.3f%%\n", avg, p99, cpu20)
	}

	// Baseline energy VAD (threshold -35 dBFS = 0.0178)
	fmt.Printf("  Energy VAD (-35dB):")
	for _, p := range profiles {
		hits := 0
		for _, fr := range p.frames {
			samples := make([]int16, frameSamples)
			for i := range frameSamples {
				samples[i] = int16(binary.LittleEndian.Uint16(fr[i*2:]))
			}
			if rms(samples) > 0.0178 {
				hits++
			}
		}
		fmt.Printf("  %s=%5.1f%%", p.name, float64(hits)/float64(len(p.frames))*100)
	}
	fmt.Println()
}

func rms(samples []int16) float64 {
	if len(samples) == 0 {
		return 0
	}
	var sum float64
	for _, s := range samples {
		v := float64(s) / 32768.0
		sum += v * v
	}
	return math.Sqrt(sum / float64(len(samples)))
}

func stats(d []time.Duration) (avg, p99 time.Duration) {
	if len(d) == 0 {
		return 0, 0
	}
	cp := make([]time.Duration, len(d))
	copy(cp, d)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	var sum time.Duration
	for _, x := range cp {
		sum += x
	}
	avg = sum / time.Duration(len(cp))
	idx := int(float64(len(cp)-1) * 0.99)
	return avg, cp[idx]
}
