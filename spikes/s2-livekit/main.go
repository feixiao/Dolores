// S2 spike: LiveKit Go SDK v2 end-to-end verification.
//
// Verifies:
//  1. Signed JWT with participant identity & metadata (account_id, session_id) + minimal VideoGrant
//  2. Client publishes 48kHz Opus audio track via LocalSampleTrack
//  3. Agent verifies participant identity/metadata, subscribes to Client track, decodes Opus->PCM,
//     re-encodes PCM->Opus, and publishes Agent audio track back to room
//  4. Client subscribes to Agent track and decodes echoed PCM, measuring audio roundtrip & RMS
//  5. Reliable DataChannel JSON envelope roundtrip (playback.flush -> response.cancel)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"sync/atomic"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/yourname/dolores/spikes/s3-codec/opus"
)

type ParticipantMeta struct {
	AccountID string `json:"account_id"`
	SessionID string `json:"session_id"`
	Role      string `json:"role,omitempty"`
}

type ControlEnvelope struct {
	Type      string `json:"type"`
	SessionID string `json:"session_id"`
	TurnID    int    `json:"turn_id"`
	Seq       int    `json:"seq"`
	SentAtNs  int64  `json:"sent_at_ns"`
}

func mintToken(apiKey, apiSecret, room, identity string, meta ParticipantMeta, isClient bool) (string, error) {
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return "", err
	}
	t := true
	f := false
	grant := &auth.VideoGrant{
		RoomJoin:             true,
		Room:                 room,
		CanSubscribe:         &t,
		CanPublishData:       &t,
		CanUpdateOwnMetadata: &f,
	}
	if isClient {
		grant.CanPublishSources = []string{"microphone"}
	} else {
		grant.CanPublish = &t
	}
	at := auth.NewAccessToken(apiKey, apiSecret).
		SetIdentity(identity).
		SetMetadata(string(metaBytes)).
		SetValidFor(10 * time.Minute).
		AddGrant(grant)
	return at.ToJWT()
}

func main() {
	lkURL := flag.String("url", "ws://localhost:7880", "LiveKit server URL")
	apiKey := flag.String("api-key", "devkey", "LiveKit API key")
	apiSecret := flag.String("api-secret", "secret", "LiveKit API secret")
	roomName := flag.String("room", fmt.Sprintf("spike-s2-%d", time.Now().UnixNano()), "room name")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clientMeta := ParticipantMeta{AccountID: "acct-42", SessionID: "sess-99"}
	agentMeta := ParticipantMeta{AccountID: "acct-42", SessionID: "sess-99", Role: "agent"}

	clientToken, err := mintToken(*apiKey, *apiSecret, *roomName, "user:acct-42", clientMeta, true)
	if err != nil {
		log.Fatalf("mint client token: %v", err)
	}
	agentToken, err := mintToken(*apiKey, *apiSecret, *roomName, "agent:dolores-1", agentMeta, false)
	if err != nil {
		log.Fatalf("mint agent token: %v", err)
	}

	const sampleRate = 48000
	const channels = 1
	const frameSamples = 960 // 20ms @ 48kHz

	// Agent outbound Opus track (RFC 7587 requires SDP Channels=2 for Opus; payload can be mono)
	agentTrack, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: sampleRate,
		Channels:  2,
	})
	if err != nil {
		log.Fatalf("agent NewLocalSampleTrack: %v", err)
	}

	var (
		metaVerified      atomic.Bool
		agentDecodedPkts  atomic.Int64
		agentReencoded    atomic.Int64
		clientEchoPkts    atomic.Int64
		clientEchoEnergy  atomic.Uint64
		agentAudioDone    = make(chan struct{}, 1)
		clientEchoDone    = make(chan struct{}, 1)
		clientDataRecv    = make(chan ControlEnvelope, 4)
		agentDataRecv     = make(chan ControlEnvelope, 4)
		agentTrackReady   = make(chan struct{}, 1)
	)

	// --- Connect Agent ---
	agentCB := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				var gotMeta ParticipantMeta
				if err := json.Unmarshal([]byte(rp.Metadata()), &gotMeta); err != nil {
					log.Printf("[Agent] invalid participant metadata: %v", err)
					return
				}
				if rp.Identity() == "user:acct-42" && gotMeta.AccountID == "acct-42" && gotMeta.SessionID == "sess-99" {
					metaVerified.Store(true)
					fmt.Printf("[Agent] Verified signed participant identity=%s metadata=%s\n", rp.Identity(), rp.Metadata())
				}

				dec, err := opus.NewDecoder(sampleRate, channels)
				if err != nil {
					log.Printf("[Agent] opus decoder: %v", err)
					return
				}
				defer dec.Close()
				enc, err := opus.NewEncoder(sampleRate, channels)
				if err != nil {
					log.Printf("[Agent] opus encoder: %v", err)
					return
				}
				defer enc.Close()

				pcm := make([]int16, frameSamples*2)
				outBuf := make([]byte, 4000)

				for {
					pkt, _, err := track.ReadRTP()
					if err != nil {
						return
					}
					if len(pkt.Payload) == 0 {
						continue
					}
					n, err := dec.Decode(pkt.Payload, pcm)
					if err != nil {
						continue
					}
					cnt := agentDecodedPkts.Add(1)
					if cnt == 1 {
						select {
						case agentAudioDone <- struct{}{}:
						default:
						}
					}

					// Echo decoded PCM back as freshly encoded Opus
					encLen, err := enc.Encode(pcm[:n], outBuf)
					if err != nil {
						continue
					}
					sampleCopy := make([]byte, encLen)
					copy(sampleCopy, outBuf[:encLen])
					if err := agentTrack.WriteSample(media.Sample{
						Data:     sampleCopy,
						Duration: 20 * time.Millisecond,
					}, nil); err == nil {
						agentReencoded.Add(1)
					}
				}
			},
			OnDataPacket: func(data lksdk.DataPacket, params lksdk.DataReceiveParams) {
				udp, ok := data.(*lksdk.UserDataPacket)
				if !ok {
					return
				}
				var env ControlEnvelope
				if err := json.Unmarshal(udp.Payload, &env); err == nil {
					agentDataRecv <- env
				}
			},
		},
	}

	agentRoom, err := lksdk.ConnectToRoomWithToken(*lkURL, agentToken, agentCB)
	if err != nil {
		log.Fatalf("agent connect: %v", err)
	}
	defer agentRoom.Disconnect()

	if _, err := agentRoom.LocalParticipant.PublishTrack(agentTrack, &lksdk.TrackPublicationOptions{
		Name:   "agent-voice",
		Source: livekit.TrackSource_MICROPHONE,
	}); err != nil {
		log.Fatalf("agent PublishTrack: %v", err)
	}

	// --- Connect Client ---
	clientCB := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				select {
				case agentTrackReady <- struct{}{}:
				default:
				}
				dec, err := opus.NewDecoder(sampleRate, channels)
				if err != nil {
					log.Printf("[Client] opus decoder: %v", err)
					return
				}
				defer dec.Close()
				pcm := make([]int16, frameSamples*2)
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
					rms := math.Sqrt(sumSq / float64(n))
					if rms > 0.01 {
						clientEchoEnergy.Store(math.Float64bits(rms))
						if clientEchoPkts.Add(1) == 10 {
							select {
							case clientEchoDone <- struct{}{}:
							default:
							}
						}
					}
				}
			},
			OnDataPacket: func(data lksdk.DataPacket, params lksdk.DataReceiveParams) {
				udp, ok := data.(*lksdk.UserDataPacket)
				if !ok {
					return
				}
				var env ControlEnvelope
				if err := json.Unmarshal(udp.Payload, &env); err == nil {
					clientDataRecv <- env
				}
			},
		},
	}

	clientRoom, err := lksdk.ConnectToRoomWithToken(*lkURL, clientToken, clientCB)
	if err != nil {
		log.Fatalf("client connect: %v", err)
	}
	defer clientRoom.Disconnect()

	clientTrack, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: sampleRate,
		Channels:  2,
	})
	if err != nil {
		log.Fatalf("client NewLocalSampleTrack: %v", err)
	}
	if _, err := clientRoom.LocalParticipant.PublishTrack(clientTrack, &lksdk.TrackPublicationOptions{
		Name:   "client-mic",
		Source: livekit.TrackSource_MICROPHONE,
	}); err != nil {
		log.Fatalf("client PublishTrack: %v", err)
	}

	// Wait briefly for subscription negotiation
	select {
	case <-agentTrackReady:
	case <-time.After(5 * time.Second):
		log.Fatalf("timeout waiting for client to subscribe to agent track")
	}

	// Send 75 frames (1.5s) of 440Hz sine wave at 20ms pacing
	enc, err := opus.NewEncoder(sampleRate, channels)
	if err != nil {
		log.Fatalf("client opus encoder: %v", err)
	}
	defer enc.Close()

	pcm := make([]int16, frameSamples)
	outBuf := make([]byte, 4000)
	var phase float64
	audioStart := time.Now()
	var firstEchoLatency time.Duration

	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for range 80 {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for i := range frameSamples {
					pcm[i] = int16(0.35 * 32767.0 * math.Sin(2*math.Pi*440*phase))
					phase += 1.0 / float64(sampleRate)
				}
				n, err := enc.Encode(pcm, outBuf)
				if err != nil {
					return
				}
				pkt := make([]byte, n)
				copy(pkt, outBuf[:n])
				_ = clientTrack.WriteSample(media.Sample{
					Data:     pkt,
					Duration: 20 * time.Millisecond,
				}, nil)
			}
		}
	}()

	select {
	case <-clientEchoDone:
		firstEchoLatency = time.Since(audioStart)
	case <-ctx.Done():
		log.Fatalf("timeout waiting for echoed audio (agentDecoded=%d agentReencoded=%d clientEcho=%d)",
			agentDecodedPkts.Load(), agentReencoded.Load(), clientEchoPkts.Load())
	}

	// --- DataChannel Reliable Roundtrip ---
	dcStart := time.Now()
	flushMsg := ControlEnvelope{
		Type:      "playback.flush",
		SessionID: "sess-99",
		TurnID:    1,
		Seq:       1,
		SentAtNs:  dcStart.UnixNano(),
	}
	payload, _ := json.Marshal(flushMsg)
	if err := agentRoom.LocalParticipant.PublishDataPacket(
		&lksdk.UserDataPacket{Payload: payload, Topic: "dolores.control"},
		lksdk.WithDataPublishReliable(true),
	); err != nil {
		log.Fatalf("agent PublishDataPacket: %v", err)
	}

	var dcOneWay time.Duration
	select {
	case got := <-clientDataRecv:
		dcOneWay = time.Since(time.Unix(0, got.SentAtNs))
		if got.Type != "playback.flush" || got.SessionID != "sess-99" {
			log.Fatalf("unexpected client data msg: %+v", got)
		}
		reply := ControlEnvelope{
			Type:      "response.cancel",
			SessionID: got.SessionID,
			TurnID:    got.TurnID,
			Seq:       2,
			SentAtNs:  time.Now().UnixNano(),
		}
		rPayload, _ := json.Marshal(reply)
		if err := clientRoom.LocalParticipant.PublishDataPacket(
			&lksdk.UserDataPacket{Payload: rPayload, Topic: "dolores.control"},
			lksdk.WithDataPublishReliable(true),
		); err != nil {
			log.Fatalf("client PublishDataPacket: %v", err)
		}
	case <-ctx.Done():
		log.Fatalf("timeout waiting for DataChannel message at client")
	}

	var dcRTT time.Duration
	select {
	case got := <-agentDataRecv:
		dcRTT = time.Since(dcStart)
		if got.Type != "response.cancel" || got.Seq != 2 {
			log.Fatalf("unexpected agent data msg: %+v", got)
		}
	case <-ctx.Done():
		log.Fatalf("timeout waiting for DataChannel reply at agent")
	}

	fmt.Printf("S2 PASS:\n")
	fmt.Printf("  signed_metadata_verified : %v\n", metaVerified.Load())
	fmt.Printf("  agent_decoded_packets    : %d\n", agentDecodedPkts.Load())
	fmt.Printf("  agent_reencoded_packets  : %d\n", agentReencoded.Load())
	fmt.Printf("  client_echo_packets      : %d (rms=%.4f)\n", clientEchoPkts.Load(), math.Float64frombits(clientEchoEnergy.Load()))
	fmt.Printf("  audio_10pkts_elapsed     : %v\n", firstEchoLatency)
	fmt.Printf("  datachannel_one_way      : %v\n", dcOneWay)
	fmt.Printf("  datachannel_rtt          : %v\n", dcRTT)
}
