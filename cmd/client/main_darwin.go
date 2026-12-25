//go:build darwin

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	lkproto "github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/livekit"
)

type authTokenResp struct {
	AccessToken string    `json:"access_token"`
	ExpiresAt   time.Time `json:"expires_at"`
	AccountID   string    `json:"account_id"`
}

type sessionResp struct {
	SessionID    string    `json:"session_id"`
	RoomName     string    `json:"room_name"`
	LiveKitURL   string    `json:"livekit_url"`
	LiveKitToken string    `json:"livekit_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	Resumed      bool      `json:"resumed"`
}

type apiClient struct {
	baseURL    string
	httpClient *http.Client
	accessTok  string
}

func (c *apiClient) exchangeKey(ctx context.Context, apiKey string) (authTokenResp, error) {
	body, _ := json.Marshal(map[string]string{"api_key": apiKey})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/auth/token", bytes.NewReader(body))
	if err != nil {
		return authTokenResp{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	var out authTokenResp
	if err := c.doJSON(req, &out); err != nil {
		return out, err
	}
	c.accessTok = out.AccessToken
	return out, nil
}

func (c *apiClient) createOrResumeSession(ctx context.Context, sessionID string) (sessionResp, error) {
	body, _ := json.Marshal(map[string]string{"session_id": sessionID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/sessions", bytes.NewReader(body))
	if err != nil {
		return sessionResp{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.accessTok)
	req.Header.Set("Content-Type", "application/json")
	var out sessionResp
	err = c.doJSON(req, &out)
	return out, err
}

func (c *apiClient) renewToken(ctx context.Context, sessionID string) (sessionResp, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/sessions/"+sessionID+"/token", nil)
	if err != nil {
		return sessionResp{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.accessTok)
	var out sessionResp
	err = c.doJSON(req, &out)
	return out, err
}

func (c *apiClient) closeSession(ctx context.Context, sessionID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/sessions/"+sessionID, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.accessTok)
	return c.doJSON(req, nil)
}

func (c *apiClient) doJSON(req *http.Request, out any) error {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func main() {
	serverURL := flag.String("server", "http://127.0.0.1:8080", "Dolores API server base URL")
	apiKey := flag.String("api-key", os.Getenv("DOLORES_API_KEY"), "Account API key")
	sessionID := flag.String("session", "", "Optional existing session_id to resume")
	listDevs := flag.Bool("devices", false, "List CoreAudio input/output devices and exit")
	inDev := flag.Uint("in", 0, "CoreAudio input device ID (0 = default)")
	outDev := flag.Uint("out", 0, "CoreAudio output device ID (0 = default)")
	flag.Parse()

	if *listDevs {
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

	if *apiKey == "" {
		log.Fatal("missing -api-key or DOLORES_API_KEY")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client := &apiClient{
		baseURL:    strings.TrimRight(*serverURL, "/"),
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}

	authResp, err := client.exchangeKey(ctx, *apiKey)
	if err != nil {
		log.Fatalf("auth failed: %v", err)
	}
	fmt.Printf("Authenticated as account=%s\n", authResp.AccountID)

	sess, err := client.createOrResumeSession(ctx, *sessionID)
	if err != nil {
		log.Fatalf("create/resume session failed: %v", err)
	}
	fmt.Printf("Session=%s room=%s resumed=%v\n", sess.SessionID, sess.RoomName, sess.Resumed)

	vpio, err := audio.NewVoiceProcessingIO(audio.VPIOConfig{
		SampleRate:     audio.SampleRate48k,
		Channels:       audio.ChannelsMono,
		InputDeviceID:  uint32(*inDev),
		OutputDeviceID: uint32(*outDev),
	})
	if err != nil {
		log.Fatalf("VoiceProcessingIO init failed: %v", err)
	}
	defer vpio.Close()

	enc, err := audio.NewOpusEncoder(audio.SampleRate48k, audio.ChannelsMono)
	if err != nil {
		log.Fatalf("OpusEncoder init failed: %v", err)
	}
	defer enc.Close()

	micTrack, err := livekit.NewOpusSampleTrack()
	if err != nil {
		log.Fatalf("NewOpusSampleTrack failed: %v", err)
	}

	var (
		muted   atomic.Bool
		seqNum  atomic.Int32
		playWG  sync.WaitGroup
		roomMu  sync.RWMutex
		curRoom *lksdk.Room
	)

	connectRoom := func(lkURL, token string) (*lksdk.Room, error) {
		cb := &lksdk.RoomCallback{
			ParticipantCallback: lksdk.ParticipantCallback{
				OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
					if track.Kind() != webrtc.RTPCodecTypeAudio {
						return
					}
					playWG.Add(1)
					go func() {
						defer playWG.Done()
						dec, err := audio.NewOpusDecoder(audio.SampleRate48k, audio.ChannelsMono)
						if err != nil {
							log.Printf("OpusDecoder error: %v", err)
							return
						}
						defer dec.Close()
						pcm := make([]int16, audio.FrameSamples20m*2)
						for ctx.Err() == nil {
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
							vpio.WritePlayback(pcm[:n])
						}
					}()
				},
				OnDataPacket: func(pkt lksdk.DataPacket, params lksdk.DataReceiveParams) {
					env, err := livekit.DecodeDataPacket(pkt)
					if err != nil {
						return
					}
					switch env.Type {
					case livekit.EventPlaybackFlush:
						vpio.FlushPlayback()
						fmt.Println("[event] playback.flush")
					case livekit.EventStateChanged:
						p, _ := livekit.DecodePayload[livekit.StateChangedPayload](env)
						fmt.Printf("[state] %s\n", p.State)
					case livekit.EventTranscriptUser:
						p, _ := livekit.DecodePayload[livekit.TranscriptUserPayload](env)
						fmt.Printf("[user] %s (final=%v)\n", p.Text, p.Final)
					case livekit.EventAssistantText:
						p, _ := livekit.DecodePayload[livekit.AssistantTextPayload](env)
						fmt.Printf("[assistant] %s\n", p.Text)
					case livekit.EventError:
						p, _ := livekit.DecodePayload[livekit.ErrorPayload](env)
						fmt.Printf("[error] %s: %s\n", p.Code, p.Message)
					}
				},
			},
		}
		r, err := lksdk.ConnectToRoomWithToken(lkURL, token, cb)
		if err != nil {
			return nil, err
		}
		if _, err := r.LocalParticipant.PublishTrack(micTrack, &lksdk.TrackPublicationOptions{
			Name:   "client-mic",
			Source: lkproto.TrackSource_MICROPHONE,
		}); err != nil {
			r.Disconnect()
			return nil, err
		}
		return r, nil
	}

	room, err := connectRoom(sess.LiveKitURL, sess.LiveKitToken)
	if err != nil {
		log.Fatalf("connect LiveKit room failed: %v", err)
	}
	roomMu.Lock()
	curRoom = room
	roomMu.Unlock()

	if err := vpio.Start(); err != nil {
		room.Disconnect()
		log.Fatalf("vpio.Start failed: %v", err)
	}
	defer vpio.Stop()

	// Uplink 20ms capture -> Opus -> LiveKit loop.
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		pcm := make([]int16, audio.FrameSamples20m)
		opusOut := make([]byte, 4000)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for vpio.ReadCapture(pcm) == audio.FrameSamples20m {
					if muted.Load() {
						continue
					}
					n, err := enc.Encode(pcm, opusOut)
					if err != nil || n == 0 {
						continue
					}
					frameCopy := make([]byte, n)
					copy(frameCopy, opusOut[:n])
					_ = micTrack.WriteSample(media.Sample{
						Data:     frameCopy,
						Duration: 20 * time.Millisecond,
					}, nil)
				}
			}
		}
	}()

	// Token renewal loop before LiveKit JWT expiration.
	go func() {
		exp := sess.ExpiresAt
		for {
			renewIn := max(time.Until(exp)-60*time.Second, 15*time.Second)
			timer := time.NewTimer(renewIn)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				renewed, err := client.renewToken(ctx, sess.SessionID)
				if err != nil {
					log.Printf("token renewal failed: %v", err)
					exp = time.Now().Add(30 * time.Second)
					continue
				}
				exp = renewed.ExpiresAt
				fmt.Printf("[token] renewed (expires %s)\n", exp.Format(time.RFC3339))
			}
		}
	}()

	fmt.Println("Connected. Commands: [m]ute/unmute, [c]ancel, [r]eset, [q]uit")
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			cmd := strings.TrimSpace(scanner.Text())
			roomMu.RLock()
			r := curRoom
			roomMu.RUnlock()
			switch cmd {
			case "m", "/mute":
				next := !muted.Load()
				muted.Store(next)
				fmt.Printf("[mic] muted=%v\n", next)
			case "c", "/cancel":
				vpio.FlushPlayback()
				if r != nil {
					env, _ := livekit.NewEnvelope(livekit.EventResponseCancel, sess.SessionID, 0, int(seqNum.Add(1)), livekit.ResponseCancelPayload{Reason: "manual"})
					_ = livekit.PublishReliableEvent(r.LocalParticipant, env)
				}
			case "r", "/reset":
				vpio.FlushPlayback()
				if r != nil {
					env, _ := livekit.NewEnvelope(livekit.EventSessionReset, sess.SessionID, 0, int(seqNum.Add(1)), livekit.SessionResetPayload{})
					_ = livekit.PublishReliableEvent(r.LocalParticipant, env)
				}
			case "q", "/quit":
				stop()
				return
			}
		}
	}()

	<-ctx.Done()

	roomMu.RLock()
	if curRoom != nil {
		curRoom.Disconnect()
	}
	roomMu.RUnlock()
	playWG.Wait()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer closeCancel()
	if err := client.closeSession(closeCtx, sess.SessionID); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("close session warning: %v", err)
	}
	fmt.Println("Disconnected.")
}
