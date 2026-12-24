//go:build darwin

// S1 spike: macOS VoiceProcessingIO full-duplex 48kHz mono capture + playback verification.
//
// Modes:
//   -dev       list CoreAudio input/output devices
//   -duplex    full-duplex test: play tone (or silence) while capturing, test flush, measure AEC on vs off
//   -seconds   duration per phase (default 2)
//   -volume    test tone amplitude 0.0-0.5 (default 0.0 = silent smoke test; set e.g. 0.15 for speaker AEC test)
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"time"

	"github.com/yourname/dolores/spikes/s1-audio/audio"
)

func main() {
	listDev := flag.Bool("dev", false, "list audio devices")
	inDev := flag.Uint("in", 0, "input device ID (0 = default)")
	outDev := flag.Uint("out", 0, "output device ID (0 = default)")
	seconds := flag.Int("seconds", 2, "seconds per capture/playback phase")
	volume := flag.Float64("volume", 0.0, "playback test tone amplitude (0.0-0.5)")
	compareAEC := flag.Bool("aec-compare", false, "compare capture RMS with VoiceProcessingIO enabled vs bypassed")
	flag.Parse()

	if *listDev {
		devs, err := audio.ListDevices()
		if err != nil {
			log.Fatalf("ListDevices: %v", err)
		}
		for _, d := range devs {
			marks := ""
			if d.IsDefaultIn {
				marks += " [DEFAULT-IN]"
			}
			if d.IsDefaultOut {
				marks += " [DEFAULT-OUT]"
			}
			fmt.Printf("ID=%-4d in=%-2d out=%-2d %s%s\n", d.ID, d.InputChannels, d.OutputChannels, d.Name, marks)
		}
		return
	}

	const sampleRate = 48000
	const channels = 1

	vpio, err := audio.NewVoiceProcessingIO(audio.Config{
		SampleRate:     sampleRate,
		Channels:       channels,
		InputDeviceID:  uint32(*inDev),
		OutputDeviceID: uint32(*outDev),
	})
	if err != nil {
		log.Fatalf("NewVoiceProcessingIO: %v", err)
	}
	defer vpio.Close()

	if err := vpio.Start(); err != nil {
		log.Fatalf("Start: %v", err)
	}
	defer vpio.Stop()

	runPhase := func(label string, bypass bool, dur time.Duration, amp float64) (rms float64, captured int, flushLatency time.Duration) {
		if err := vpio.SetBypass(bypass); err != nil {
			log.Printf("[%s] SetBypass(%v) warning: %v", label, bypass, err)
		}
		// Drain stale capture
		drain := make([]int16, 4096)
		for vpio.ReadCapture(drain) > 0 {
		}

		// Generate 20ms chunks (960 samples @ 48kHz)
		const frameSamples = 960
		playChunk := make([]int16, frameSamples)
		capBuf := make([]int16, 4096)
		var phase float64
		var sumSq float64
		var totalCap int

		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.After(dur)

		for {
			select {
			case <-deadline:
				// Verify playback flush latency
				for i := 0; i < 10; i++ {
					vpio.WritePlayback(playChunk)
				}
				t0 := time.Now()
				vpio.FlushPlayback()
				for time.Since(t0) < 100*time.Millisecond {
					if vpio.PlaybackQueued() == 0 {
						break
					}
					time.Sleep(1 * time.Millisecond)
				}
				flushLatency = time.Since(t0)
				if totalCap > 0 {
					rms = math.Sqrt(sumSq / float64(totalCap))
				}
				return rms, totalCap, flushLatency

			case <-ticker.C:
				for i := 0; i < frameSamples; i++ {
					// Multi-tone voice-band signal (300Hz + 700Hz)
					val := amp * 32767.0 * (0.6*math.Sin(2*math.Pi*300*phase) + 0.4*math.Sin(2*math.Pi*700*phase))
					playChunk[i] = int16(val)
					phase += 1.0 / float64(sampleRate)
				}
				vpio.WritePlayback(playChunk)

				for {
					n := vpio.ReadCapture(capBuf)
					if n == 0 {
						break
					}
					for i := 0; i < n; i++ {
						s := float64(capBuf[i]) / 32768.0
						sumSq += s * s
					}
					totalCap += n
				}
			}
		}
	}

	dur := time.Duration(*seconds) * time.Second
	rmsOn, capOn, flushOn := runPhase("VPIO-ON", false, dur, *volume)
	stats := vpio.Stats()
	fmt.Printf("VPIO-ON : captured=%d samples (%.2fs) rms=%.5f (%.1f dBFS) flush=%v\n",
		capOn, float64(capOn)/sampleRate, rmsOn, dbfs(rmsOn), flushOn)
	fmt.Printf("Stats   : in_cb=%d out_cb=%d cap_frames=%d play_frames=%d drops=%d underruns=%d last_in_err=%d\n",
		stats.InputCallbacks, stats.OutputCallbacks, stats.CaptureFrames, stats.PlaybackFrames,
		stats.CaptureDrops, stats.PlaybackUnderruns, stats.LastInputErr)

	if *compareAEC {
		rmsOff, capOff, _ := runPhase("VPIO-BYPASS", true, dur, *volume)
		erle := 0.0
		if rmsOn > 0 && rmsOff > 0 {
			erle = 20 * math.Log10(rmsOff/rmsOn)
		}
		fmt.Printf("VPIO-OFF: captured=%d samples (%.2fs) rms=%.5f (%.1f dBFS) | ERLE=%.1f dB\n",
			capOff, float64(capOff)/sampleRate, rmsOff, dbfs(rmsOff), erle)
	}
}

func dbfs(rms float64) float64 {
	if rms <= 1e-9 {
		return -180.0
	}
	return 20 * math.Log10(rms)
}
