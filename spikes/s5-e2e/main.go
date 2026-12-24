// S5 spike: End-to-end latency prototype combining S2 (LiveKit SFU + DataChannel),
// S3 (libopus + libsoxr + WebRTC VAD), and S4 (WS STT -> SSE LLM -> clause split -> HTTP TTS -> 20ms pacer).
//
// Measures exact wall-clock breakdown from user speech end -> first robot PCM frame at Client,
// plus barge-in trigger -> cancel LLM/TTS -> DataChannel playback.flush receipt at Client.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/maxhawkins/go-webrtcvad"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/yourname/dolores/spikes/s3-codec/opus"
	"github.com/yourname/dolores/spikes/s3-codec/resample"
	"github.com/yourname/dolores/spikes/s4-models/mockserver"
)

type FlushEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"session_id"`
	TurnID    int    `json:"turn_id"`
	Seq       int    `json:"seq"`
	SentAtNs  int64  `json:"sent_at_ns"`
}

func mintToken(apiKey, apiSecret, room, identity string) (string, error) {
	t := true
	at := auth.NewAccessToken(apiKey, apiSecret).
		SetIdentity(identity).
		SetValidFor(10 * time.Minute).
		AddGrant(&auth.VideoGrant{
			RoomJoin:       true,
			Room:           room,
			CanPublish:     &t,
			CanSubscribe:   &t,
			CanPublishData: &t,
		})
	return at.ToJWT()
}

func runProfile(name, lkURL string, vadSilence time.Duration, lat mockserver.Latencies) {
	srv := mockserver.New(lat)
	defer srv.Close()

	roomName := fmt.Sprintf("spike-s5-%s-%d", name, time.Now().UnixNano())
	agentTok, _ := mintToken("devkey", "secret", roomName, "agent:dolores")
	clientTok, _ := mintToken("devkey", "secret", roomName, "user:acct-1")

	const sampleRate = 48000
	const frame48 = 960

	agentTrack, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: sampleRate,
		Channels:  2,
	})
	if err != nil {
		log.Fatalf("agent track: %v", err)
	}

	var (
		tSpeechEnd      atomic.Int64
		tEndpointFire   atomic.Int64
		tSTTFinal       atomic.Int64
		tLLMFirstClause atomic.Int64
		tTTSFirstChunk  atomic.Int64
		tClientFirstPCM atomic.Int64
		tBargeInFlush   atomic.Int64
		firstPCMCh      = make(chan struct{}, 1)
		flushRecvCh     = make(chan time.Duration, 1)
		agentSubReady   = make(chan struct{}, 1)
		clientSubReady  = make(chan struct{}, 1)
		turnCtxMu       sync.Mutex
		turnCancel      context.CancelFunc
	)

	var agentRoom *lksdk.Room

	runTurn := func(transcript string) {
		ctx, cancel := context.WithCancel(context.Background())
		turnCtxMu.Lock()
		turnCancel = cancel
		turnCtxMu.Unlock()
		defer cancel()

		// 1. Stream LLM SSE and split first clause on '，' / '。'
		llmBody, _ := json.Marshal(map[string]string{"prompt": transcript})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.BaseURL()+"/llm/stream", bytes.NewReader(llmBody))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()

		clauseCh := make(chan string, 4)
		go func() {
			defer close(clauseCh)
			sc := bufio.NewScanner(resp.Body)
			var buf strings.Builder
			firstSent := false
			for sc.Scan() {
				line := sc.Text()
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				p := strings.TrimPrefix(line, "data: ")
				if p == "[DONE]" {
					break
				}
				var ev struct {
					Delta string `json:"delta"`
				}
				if json.Unmarshal([]byte(p), &ev) == nil && ev.Delta != "" {
					buf.WriteString(ev.Delta)
					if (!firstSent && strings.ContainsAny(ev.Delta, "，。！？,!?")) || strings.ContainsAny(ev.Delta, "。！？!?") {
						clause := buf.String()
						buf.Reset()
						if !firstSent {
							firstSent = true
							tLLMFirstClause.Store(time.Now().UnixNano())
						}
						select {
						case clauseCh <- clause:
						case <-ctx.Done():
							return
						}
					}
				}
			}
			if buf.Len() > 0 {
				select {
				case clauseCh <- buf.String():
				case <-ctx.Done():
				}
			}
		}()

		// 2. Stream TTS for each clause -> soxr 24k->48k -> opus encode -> 20ms pacer -> LiveKit
		rsUp, _ := resample.NewSoxr(24000, 48000, resample.SoxrMQ)
		defer rsUp.Close()
		enc, _ := opus.NewEncoder(48000, 1)
		defer enc.Close()

		var pcmQueue []int16
		opusBuf := make([]byte, 4000)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()

		for clause := range clauseCh {
			ttsBody, _ := json.Marshal(map[string]string{"text": clause})
			tReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.BaseURL()+"/tts/stream", bytes.NewReader(ttsBody))
			tReq.Header.Set("Content-Type", "application/json")
			tResp, err := http.DefaultClient.Do(tReq)
			if err != nil {
				return
			}
			raw := make([]byte, 960) // 20ms @ 24kHz
			for {
				n, err := io.ReadFull(tResp.Body, raw)
				if n >= 2 {
					if tTTSFirstChunk.Load() == 0 {
						tTTSFirstChunk.Store(time.Now().UnixNano())
					}
					samples24 := make([]int16, n/2)
					for i := range len(samples24) {
						samples24[i] = int16(binary.LittleEndian.Uint16(raw[i*2:]))
					}
					samples48, _ := rsUp.Process(samples24)
					pcmQueue = append(pcmQueue, samples48...)

					for len(pcmQueue) >= frame48 {
						select {
						case <-ctx.Done():
							tResp.Body.Close()
							return
						case <-ticker.C:
							frame := pcmQueue[:frame48]
							pcmQueue = pcmQueue[frame48:]
							el, err := enc.Encode(frame, opusBuf)
							if err != nil {
								continue
							}
							pkt := make([]byte, el)
							copy(pkt, opusBuf[:el])
							_ = agentTrack.WriteSample(media.Sample{
								Data:     pkt,
								Duration: 20 * time.Millisecond,
							}, nil)
						}
					}
				}
				if err != nil {
					break
				}
			}
			tResp.Body.Close()
		}
	}

	// Agent Room
	agentCB := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				select {
				case agentSubReady <- struct{}{}:
				default:
				}
				dec, _ := opus.NewDecoder(48000, 1)
				defer dec.Close()
				rsDown, _ := resample.NewSoxr(48000, 16000, resample.SoxrMQ)
				defer rsDown.Close()
				vad, _ := webrtcvad.New()
				_ = vad.SetMode(2)

				wsURL := "ws" + strings.TrimPrefix(srv.BaseURL(), "http") + "/stt/ws"
				var wsConn *websocket.Conn
				var inSpeech bool
				var silentFrames int
				silenceThresholdFrames := int(vadSilence / (20 * time.Millisecond))
				var pcm16Acc []int16
				pcm48 := make([]int16, frame48*2)
				vadBytes := make([]byte, 320*2)
				turnTriggered := false

				for {
					pkt, _, err := track.ReadRTP()
					if err != nil {
						return
					}
					if len(pkt.Payload) == 0 || turnTriggered {
						continue
					}
					n, err := dec.Decode(pkt.Payload, pcm48)
					if err != nil || n == 0 {
						continue
					}
					p16, err := rsDown.Process(pcm48[:n])
					if err != nil {
						continue
					}
					pcm16Acc = append(pcm16Acc, p16...)

					for len(pcm16Acc) >= 320 {
						chunk := pcm16Acc[:320]
						pcm16Acc = pcm16Acc[320:]
						for i := range 320 {
							binary.LittleEndian.PutUint16(vadBytes[i*2:], uint16(chunk[i]))
						}
						active, _ := vad.Process(16000, vadBytes)
						if active {
							if !inSpeech {
								inSpeech = true
								wsConn, _, _ = websocket.DefaultDialer.Dial(wsURL, nil)
							}
							silentFrames = 0
							if wsConn != nil {
								_ = wsConn.WriteMessage(websocket.BinaryMessage, vadBytes)
							}
						} else if inSpeech {
							silentFrames++
							if wsConn != nil {
								_ = wsConn.WriteMessage(websocket.BinaryMessage, vadBytes)
							}
							if silentFrames >= silenceThresholdFrames {
								turnTriggered = true
								tEndpointFire.Store(time.Now().UnixNano())
								if wsConn != nil {
									_ = wsConn.WriteJSON(map[string]string{"type": "finalize"})
									var transcript string
									for {
										var msg map[string]any
										if err := wsConn.ReadJSON(&msg); err != nil {
											break
										}
										if msg["type"] == "final" {
											transcript = fmt.Sprint(msg["text"])
											break
										}
									}
									wsConn.Close()
									tSTTFinal.Store(time.Now().UnixNano())
									go runTurn(transcript)
								}
								break
							}
						}
					}
				}
			},
		},
	}

	var errConn error
	agentRoom, errConn = lksdk.ConnectToRoomWithToken(lkURL, agentTok, agentCB)
	if errConn != nil {
		log.Fatalf("agent connect: %v", errConn)
	}
	defer agentRoom.Disconnect()
	if _, err := agentRoom.LocalParticipant.PublishTrack(agentTrack, &lksdk.TrackPublicationOptions{
		Name:   "agent-voice",
		Source: livekit.TrackSource_MICROPHONE,
	}); err != nil {
		log.Fatalf("agent publish: %v", err)
	}

	// Client Room
	clientCB := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				select {
				case clientSubReady <- struct{}{}:
				default:
				}
				dec, _ := opus.NewDecoder(48000, 1)
				defer dec.Close()
				pcm := make([]int16, frame48*2)
				for {
					pkt, _, err := track.ReadRTP()
					if err != nil {
						return
					}
					if len(pkt.Payload) == 0 {
						continue
					}
					n, err := dec.Decode(pkt.Payload, pcm)
					if err != nil || n == 0 {
						continue
					}
					var sumSq float64
					for i := range n {
						s := float64(pcm[i]) / 32768.0
						sumSq += s * s
					}
					if math.Sqrt(sumSq/float64(n)) > 0.02 && tClientFirstPCM.CompareAndSwap(0, time.Now().UnixNano()) {
						select {
						case firstPCMCh <- struct{}{}:
						default:
						}
					}
				}
			},
			OnDataPacket: func(data lksdk.DataPacket, params lksdk.DataReceiveParams) {
				udp, ok := data.(*lksdk.UserDataPacket)
				if !ok {
					return
				}
				var ev FlushEvent
				if json.Unmarshal(udp.Payload, &ev) == nil && ev.Type == "playback.flush" {
					flushRecvCh <- time.Since(time.Unix(0, ev.SentAtNs))
				}
			},
		},
	}

	clientRoom, err := lksdk.ConnectToRoomWithToken(lkURL, clientTok, clientCB)
	if err != nil {
		log.Fatalf("client connect: %v", err)
	}
	defer clientRoom.Disconnect()

	clientTrack, _ := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: sampleRate,
		Channels:  2,
	})
	if _, err := clientRoom.LocalParticipant.PublishTrack(clientTrack, &lksdk.TrackPublicationOptions{
		Name:   "client-mic",
		Source: livekit.TrackSource_MICROPHONE,
	}); err != nil {
		log.Fatalf("client publish: %v", err)
	}

	// Wait for mutual subscription
	select {
	case <-clientSubReady:
	case <-time.After(5 * time.Second):
		log.Fatalf("timeout waiting for client subscription")
	}

	// Client sends 600ms of voiced speech (30 frames) followed by 800ms of silence (40 frames)
	enc, _ := opus.NewEncoder(48000, 1)
	defer enc.Close()
	pcm := make([]int16, frame48)
	opusBuf := make([]byte, 4000)
	var phase float64

	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		// 10 silent warm-up frames so LiveKit/Opus link is live
		for range 10 {
			<-ticker.C
			n, _ := enc.Encode(pcm, opusBuf)
			pkt := make([]byte, n)
			copy(pkt, opusBuf[:n])
			_ = clientTrack.WriteSample(media.Sample{Data: pkt, Duration: 20 * time.Millisecond}, nil)
		}
		// 30 frames (600ms) of formant speech
		for range 30 {
			<-ticker.C
			for i := range frame48 {
				f0 := 150.0 + 20.0*math.Sin(2*math.Pi*2*phase)
				val := 0.25 * (0.5*math.Sin(2*math.Pi*f0*phase) + 0.35*math.Sin(2*math.Pi*3*f0*phase) + 0.2*math.Sin(2*math.Pi*6*f0*phase))
				pcm[i] = int16(val * 32767)
				phase += 1.0 / float64(sampleRate)
			}
			n, _ := enc.Encode(pcm, opusBuf)
			pkt := make([]byte, n)
			copy(pkt, opusBuf[:n])
			_ = clientTrack.WriteSample(media.Sample{Data: pkt, Duration: 20 * time.Millisecond}, nil)
		}
		// User stops speaking RIGHT NOW
		tSpeechEnd.Store(time.Now().UnixNano())
		clear(pcm)
		for range 60 {
			<-ticker.C
			n, _ := enc.Encode(pcm, opusBuf)
			pkt := make([]byte, n)
			copy(pkt, opusBuf[:n])
			_ = clientTrack.WriteSample(media.Sample{Data: pkt, Duration: 20 * time.Millisecond}, nil)
		}
	}()

	select {
	case <-firstPCMCh:
	case <-time.After(10 * time.Second):
		log.Fatalf("[%s] timeout waiting for first robot PCM frame", name)
	}

	// Simulate barge-in while agent is speaking: cancel LLM/TTS + send playback.flush
	bargeStart := time.Now()
	turnCtxMu.Lock()
	if turnCancel != nil {
		turnCancel()
	}
	turnCtxMu.Unlock()
	evBytes, _ := json.Marshal(FlushEvent{
		Type:      "playback.flush",
		SessionID: "sess-1",
		TurnID:    1,
		Seq:       1,
		SentAtNs:  bargeStart.UnixNano(),
	})
	_ = agentRoom.LocalParticipant.PublishDataPacket(
		&lksdk.UserDataPacket{Payload: evBytes, Topic: "dolores.control"},
		lksdk.WithDataPublishReliable(true),
	)
	select {
	case fl := <-flushRecvCh:
		tBargeInFlush.Store(int64(fl))
	case <-time.After(2 * time.Second):
		log.Fatalf("[%s] timeout waiting for playback.flush", name)
	}

	ms := func(a, b int64) float64 { return float64(b-a) / 1e6 }
	t0 := tSpeechEnd.Load()
	t1 := tEndpointFire.Load()
	t2 := tSTTFinal.Load()
	t3 := tLLMFirstClause.Load()
	t4 := tTTSFirstChunk.Load()
	t5 := tClientFirstPCM.Load()

	fmt.Printf("\n=== S5 Profile: %s (VAD silence=%v) ===\n", name, vadSilence)
	fmt.Printf("  speech_end -> vad_endpoint    : %6.1f ms\n", ms(t0, t1))
	fmt.Printf("  vad_endpoint -> stt_final     : %6.1f ms\n", ms(t1, t2))
	fmt.Printf("  stt_final -> llm_first_clause : %6.1f ms\n", ms(t2, t3))
	fmt.Printf("  llm_clause -> tts_first_chunk : %6.1f ms\n", ms(t3, t4))
	fmt.Printf("  tts_chunk -> client_first_pcm : %6.1f ms\n", ms(t4, t5))
	fmt.Printf("  TOTAL (speech_end -> audio)   : %6.1f ms  (target P50 <= 1500 ms)\n", ms(t0, t5))
	fmt.Printf("  barge_in -> client flush recv : %6.2f ms  (+ ~9ms VPIO flush -> target <= 300 ms)\n", float64(tBargeInFlush.Load())/1e6)
}

func main() {
	lkURL := flag.String("url", "ws://127.0.0.1:7880", "LiveKit server URL")
	flag.Parse()

	// 1. Infrastructure-only baseline (0ms simulated model latency, 500ms VAD silence)
	runProfile("infra-only", *lkURL, 500*time.Millisecond, mockserver.Latencies{})

	// 2. Realistic streaming cloud providers (STT 120ms, LLM TTFT 300ms + 25ms/tok, TTS TTFB 180ms)
	runProfile("realistic-streaming", *lkURL, 500*time.Millisecond, mockserver.Latencies{
		STTPartialDelay: 40 * time.Millisecond,
		STTFinalDelay:   120 * time.Millisecond,
		LLMTTFT:         300 * time.Millisecond,
		LLMTokenCadence: 25 * time.Millisecond,
		TTSTTFB:         180 * time.Millisecond,
		TTSChunkCadence: 10 * time.Millisecond,
	})
}
