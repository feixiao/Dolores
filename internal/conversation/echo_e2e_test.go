package conversation_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lkproto "github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/yourname/dolores/internal/api"
	"github.com/yourname/dolores/internal/audio"
	"github.com/yourname/dolores/internal/config"
	"github.com/yourname/dolores/internal/conversation"
	"github.com/yourname/dolores/internal/livekit"
	"github.com/yourname/dolores/internal/memory"
)

func TestAgentManagerLifecycleAndIdleClose(t *testing.T) {
	store := memory.NewMemStore()
	if _, err := store.CreateSession(context.Background(), memory.Session{
		ID:        "sess-1",
		AccountID: "acct-1",
		RoomName:  "room-1",
		Status:    memory.SessionStatusActive,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	minter := livekit.NewTokenMinter("devkey", "secret-key-for-testing-123456", 10*time.Minute)
	var starts atomic.Int32
	idleExit := make(chan struct{}, 1)

	mgr := conversation.NewAgentManager("ws://127.0.0.1:7880", minter, store, 80*time.Millisecond,
		func(ctx context.Context, cfg conversation.WorkerConfig) error {
			n := starts.Add(1)
			cfg.Ready()
			if n == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			// Simulate idle exit on second start
			select {
			case <-time.After(40 * time.Millisecond):
				close(idleExit)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := mgr.EnsureAgent(ctx, "acct-1", "sess-1", "room-1"); err != nil {
		t.Fatalf("EnsureAgent 1: %v", err)
	}
	// Idempotent for same room
	if err := mgr.EnsureAgent(ctx, "acct-1", "sess-1", "room-1"); err != nil {
		t.Fatalf("EnsureAgent idempotent: %v", err)
	}
	if starts.Load() != 1 || mgr.ActiveCount() != 1 {
		t.Fatalf("starts=%d active=%d, want 1/1", starts.Load(), mgr.ActiveCount())
	}

	// New room replaces old worker
	if err := mgr.EnsureAgent(ctx, "acct-1", "sess-1", "room-2"); err != nil {
		t.Fatalf("EnsureAgent replace: %v", err)
	}
	if starts.Load() != 2 {
		t.Fatalf("starts=%d, want 2", starts.Load())
	}

	<-idleExit
	// Wait briefly for manager cleanup & store CloseSession
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if !mgr.HasActiveAgent("sess-1") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if mgr.HasActiveAgent("sess-1") {
		t.Fatal("expected idle agent to be removed")
	}
	sess, err := store.GetSession(ctx, "acct-1", "sess-1")
	if err != nil || sess.Status != memory.SessionStatusClosed {
		t.Fatalf("expected session closed after idle exit, got %+v err=%v", sess, err)
	}
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free udp port: %v", err)
	}
	port := pc.LocalAddr().(*net.UDPAddr).Port
	pc.Close()
	return port
}

func TestEchoBotEndToEndWithLiveKit(t *testing.T) {
	lkBin, err := exec.LookPath("livekit-server")
	if err != nil {
		t.Skip("livekit-server binary not found; skipping LiveKit Echo Bot E2E test")
	}

	httpPort := freeTCPPort(t)
	tcpPort := freeTCPPort(t)
	udpPort := freeUDPPort(t)
	lkConf := fmt.Sprintf("port: %d\nbind_addresses:\n  - 127.0.0.1\nrtc:\n  tcp_port: %d\n  udp_port: %d\n  use_external_ip: false\nkeys:\n  devkey: secret\nlogging:\n  level: warn\n", httpPort, tcpPort, udpPort)

	lkCtx, lkCancel := context.WithCancel(context.Background())
	defer lkCancel()
	cmd := exec.CommandContext(lkCtx, lkBin, "--config-body", lkConf)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start livekit-server: %v", err)
	}
	defer func() {
		lkCancel()
		_ = cmd.Wait()
	}()

	lkHTTP := fmt.Sprintf("http://127.0.0.1:%d/", httpPort)
	lkWS := fmt.Sprintf("ws://127.0.0.1:%d", httpPort)
	ready := false
	for range 40 {
		if resp, err := http.Get(lkHTTP); err == nil {
			resp.Body.Close()
			ready = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatal("livekit-server did not become ready in time")
	}

	cfg := &config.Config{
		Server: config.ServerConfig{InstanceID: "e2e-1"},
		Auth: config.AuthConfig{
			TokenSigningSecret: "e2e-signing-secret-32-bytes-long!!",
			AccessTokenTTL:     10 * time.Minute,
			APIKeys:            []config.APIKeyConfig{{AccountID: "acct-e2e", Key: "key-e2e"}},
		},
		LiveKit: config.LiveKitConfig{
			URL:        lkWS,
			APIKey:     "devkey",
			APISecret:  "secret",
			TokenTTL:   10 * time.Minute,
			RoomPrefix: "e2e-",
		},
		Postgres: config.PostgresConfig{Mode: "memory"},
		Session: config.SessionConfig{
			RetentionWindow:         5 * time.Minute,
			IdleTimeout:             30 * time.Second,
			MaxConcurrentPerAccount: 1,
			CreateRateLimitPerMin:   30,
			CreateRateLimitBurst:    10,
			ResumeMismatchPolicy:    "reject",
			EchoMode:                true,
		},
	}
	cfg.ApplyDefaults()

	store := memory.NewMemStore()
	auth, err := api.NewHMACAuthenticator(cfg.Auth.TokenSigningSecret, cfg.Auth.AccessTokenTTL, cfg.Auth.APIKeys)
	if err != nil {
		t.Fatalf("auth init: %v", err)
	}
	minter := livekit.NewTokenMinter(cfg.LiveKit.APIKey, cfg.LiveKit.APISecret, cfg.LiveKit.TokenTTL)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := conversation.NewAgentManager(cfg.LiveKit.URL, minter, store, cfg.Session.IdleTimeout, conversation.EchoWorker, logger)
	defer mgr.Shutdown(context.Background())

	apiSrv := api.NewServer(cfg, store, auth, minter, mgr, logger)
	ts := httptest.NewServer(apiSrv.Handler())
	defer ts.Close()

	// 1. Exchange API key -> short-lived access token
	authBody, _ := json.Marshal(map[string]string{"api_key": "key-e2e"})
	resp, err := http.Post(ts.URL+"/auth/token", "application/json", bytes.NewReader(authBody))
	if err != nil {
		t.Fatalf("POST /auth/token: %v", err)
	}
	var tokResp api.AccessToken
	_ = json.NewDecoder(resp.Body).Decode(&tokResp)
	resp.Body.Close()

	// 2. Create session (dispatches EchoWorker into room)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/sessions", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Authorization", "Bearer "+tokResp.Token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /sessions: %v", err)
	}
	var sessResp struct {
		SessionID    string `json:"session_id"`
		RoomName     string `json:"room_name"`
		LiveKitURL   string `json:"livekit_url"`
		LiveKitToken string `json:"livekit_token"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&sessResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || sessResp.LiveKitToken == "" {
		t.Fatalf("POST /sessions failed: status=%d resp=%+v", resp.StatusCode, sessResp)
	}

	// 3. Connect test client to LiveKit room
	var (
		echoedSamples atomic.Int64
		energyMu      syncEnergy
		flushRecv     = make(chan livekit.Envelope, 4)
		agentTrackSub = make(chan struct{}, 1)
	)

	cb := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				select {
				case agentTrackSub <- struct{}{}:
				default:
				}
				go func() {
					dec, err := audio.NewOpusDecoder(audio.SampleRate48k, audio.ChannelsMono)
					if err != nil {
						return
					}
					defer dec.Close()
					pcm := make([]int16, audio.FrameSamples20m*2)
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
						var sum float64
						for i := range n {
							s := float64(pcm[i]) / 32768.0
							sum += s * s
						}
						energyMu.add(sum, int64(n))
						echoedSamples.Add(int64(n))
					}
				}()
			},
			OnDataPacket: func(pkt lksdk.DataPacket, _ lksdk.DataReceiveParams) {
				env, err := livekit.DecodeDataPacket(pkt)
				if err == nil && env.Type == livekit.EventPlaybackFlush {
					flushRecv <- env
				}
			},
		},
	}

	clientRoom, err := lksdk.ConnectToRoomWithToken(sessResp.LiveKitURL, sessResp.LiveKitToken, cb)
	if err != nil {
		t.Fatalf("client ConnectToRoomWithToken: %v", err)
	}
	defer clientRoom.Disconnect()

	micTrack, err := livekit.NewOpusSampleTrack()
	if err != nil {
		t.Fatalf("NewOpusSampleTrack: %v", err)
	}
	if _, err := clientRoom.LocalParticipant.PublishTrack(micTrack, &lksdk.TrackPublicationOptions{
		Name:   "test-mic",
		Source: lkproto.TrackSource_MICROPHONE,
	}); err != nil {
		t.Fatalf("client PublishTrack: %v", err)
	}

	select {
	case <-agentTrackSub:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for EchoWorker audio track")
	}

	// Send 15 frames (300ms) of 440Hz sine tone and verify echoed audio RMS.
	enc, err := audio.NewOpusEncoder(audio.SampleRate48k, audio.ChannelsMono)
	if err != nil {
		t.Fatalf("NewOpusEncoder: %v", err)
	}
	defer enc.Close()

	pcmIn := make([]int16, audio.FrameSamples20m)
	opusBuf := make([]byte, 4000)
	var phase float64
	for range 15 {
		for i := range audio.FrameSamples20m {
			pcmIn[i] = int16(0.35 * 32767.0 * math.Sin(2*math.Pi*440*phase))
			phase += 1.0 / audio.SampleRate48k
		}
		n, err := enc.Encode(pcmIn, opusBuf)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		pkt := make([]byte, n)
		copy(pkt, opusBuf[:n])
		if err := micTrack.WriteSample(media.Sample{Data: pkt, Duration: 20 * time.Millisecond}, nil); err != nil {
			t.Fatalf("WriteSample: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if echoedSamples.Load() >= 5*audio.FrameSamples20m {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	rms, count := energyMu.rms()
	if count < 5*audio.FrameSamples20m || rms < 0.15 {
		t.Fatalf("echoed audio insufficient: samples=%d rms=%.4f (want >= 4800 samples, rms >= 0.15)", count, rms)
	}

	// 4. Verify DataChannel response.cancel -> playback.flush roundtrip
	cancelEnv, err := livekit.NewEnvelope(livekit.EventResponseCancel, sessResp.SessionID, 1, 1, livekit.ResponseCancelPayload{Reason: "e2e"})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := livekit.PublishReliableEvent(clientRoom.LocalParticipant, cancelEnv); err != nil {
		t.Fatalf("PublishReliableEvent: %v", err)
	}
	select {
	case got := <-flushRecv:
		if got.SessionID != sessResp.SessionID || got.Type != livekit.EventPlaybackFlush {
			t.Fatalf("unexpected flush event: %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for playback.flush from EchoWorker")
	}

	// 5. Delete session via API and verify agent stops
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/sessions/"+sessResp.SessionID, nil)
	delReq.Header.Set("Authorization", "Bearer "+tokResp.Token)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE /sessions: %v", err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /sessions = %d, want 200", delResp.StatusCode)
	}
	if mgr.HasActiveAgent(sessResp.SessionID) {
		t.Fatal("expected agent stopped after DELETE /sessions")
	}
}

type syncEnergy struct {
	mu    sync.Mutex
	sumSq float64
	n     int64
}

func (e *syncEnergy) add(sumSq float64, n int64) {
	e.mu.Lock()
	e.sumSq += sumSq
	e.n += n
	e.mu.Unlock()
}

func (e *syncEnergy) rms() (float64, int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.n == 0 {
		return 0, 0
	}
	return math.Sqrt(e.sumSq / float64(e.n)), e.n
}
