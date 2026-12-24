package conversation

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	lkproto "github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/yourname/dolores/internal/audio"
	"github.com/yourname/dolores/internal/livekit"
)

// EchoWorker joins a LiveKit room as the session Agent, verifies the user's
// signed participant metadata, echoes decoded Opus audio back to the room,
// and handles DataChannel control envelopes (Phase 2 verification worker).
func EchoWorker(ctx context.Context, cfg WorkerConfig) error {
	agentTrack, err := livekit.NewOpusSampleTrack()
	if err != nil {
		return fmt.Errorf("create agent opus track: %w", err)
	}

	var (
		room       *lksdk.Room
		lastActive atomic.Int64
		turnID     atomic.Int32
		eventSeq   atomic.Int32
		flushedGen atomic.Int64
		publishMu  sync.Mutex
		workerWG   sync.WaitGroup
	)
	lastActive.Store(time.Now().UnixNano())

	sendEvent := func(typ livekit.EventType, payload any) {
		if room == nil || room.LocalParticipant == nil {
			return
		}
		seq := int(eventSeq.Add(1))
		env, err := livekit.NewEnvelope(typ, cfg.SessionID, int(turnID.Load()), seq, payload)
		if err != nil {
			return
		}
		publishMu.Lock()
		defer publishMu.Unlock()
		if err := livekit.PublishReliableEvent(room.LocalParticipant, env); err != nil && cfg.Logger != nil {
			cfg.Logger.Debug("publish event failed", "type", typ, "err", err)
		}
	}

	cb := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
				if track.Kind() != webrtc.RTPCodecTypeAudio {
					return
				}
				if _, err := livekit.VerifyUserParticipant(rp.Identity(), rp.Metadata(), cfg.AccountID, cfg.SessionID); err != nil {
					if cfg.Logger != nil {
						cfg.Logger.Warn("ignoring track from unverified participant", "identity", rp.Identity(), "err", err)
					}
					return
				}
				lastActive.Store(time.Now().UnixNano())
				sendEvent(livekit.EventStateChanged, livekit.StateChangedPayload{State: livekit.StateListening})

				workerWG.Add(1)
				go func() {
					defer workerWG.Done()
					echoTrackLoop(ctx, track, agentTrack, &lastActive, &flushedGen, cfg.Logger)
				}()
			},
			OnDataPacket: func(pkt lksdk.DataPacket, params lksdk.DataReceiveParams) {
				if params.SenderIdentity != "" && params.SenderIdentity != livekit.UserIdentity(cfg.AccountID) {
					return
				}
				env, err := livekit.DecodeDataPacket(pkt)
				if err != nil || env.SessionID != cfg.SessionID {
					return
				}
				lastActive.Store(time.Now().UnixNano())
				switch env.Type {
				case livekit.EventResponseCancel:
					flushedGen.Add(1)
					turnID.Add(1)
					sendEvent(livekit.EventPlaybackFlush, livekit.PlaybackFlushPayload{Reason: "user_cancel"})
					sendEvent(livekit.EventStateChanged, livekit.StateChangedPayload{State: livekit.StateListening})
				case livekit.EventSessionReset:
					flushedGen.Add(1)
					turnID.Store(0)
					sendEvent(livekit.EventPlaybackFlush, livekit.PlaybackFlushPayload{Reason: "session_reset"})
					sendEvent(livekit.EventStateChanged, livekit.StateChangedPayload{State: livekit.StateListening})
				}
			},
		},
	}

	room, err = lksdk.ConnectToRoomWithToken(cfg.LiveKitURL, cfg.AgentToken, cb)
	if err != nil {
		return fmt.Errorf("agent connect to room: %w", err)
	}
	defer func() {
		room.Disconnect()
		workerWG.Wait()
	}()

	if _, err := room.LocalParticipant.PublishTrack(agentTrack, &lksdk.TrackPublicationOptions{
		Name:   "agent-voice",
		Source: lkproto.TrackSource_MICROPHONE,
	}); err != nil {
		return fmt.Errorf("agent publish track: %w", err)
	}

	if cfg.Ready != nil {
		cfg.Ready()
	}

	idleTimeout := cfg.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	checkInterval := min(idleTimeout/4, 5*time.Second)
	if checkInterval < 50*time.Millisecond {
		checkInterval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			last := time.Unix(0, lastActive.Load())
			if time.Since(last) >= idleTimeout {
				if cfg.Logger != nil {
					cfg.Logger.Info("agent idle timeout reached", "idle_for", time.Since(last))
				}
				return nil
			}
		}
	}
}

func echoTrackLoop(
	ctx context.Context,
	remoteTrack *webrtc.TrackRemote,
	agentTrack *lksdk.LocalSampleTrack,
	lastActive *atomic.Int64,
	flushedGen *atomic.Int64,
	logger *slog.Logger,
) {
	dec, err := audio.NewOpusDecoder(audio.SampleRate48k, audio.ChannelsMono)
	if err != nil {
		if logger != nil {
			logger.Error("create opus decoder failed", "err", err)
		}
		return
	}
	defer dec.Close()

	enc, err := audio.NewOpusEncoder(audio.SampleRate48k, audio.ChannelsMono)
	if err != nil {
		if logger != nil {
			logger.Error("create opus encoder failed", "err", err)
		}
		return
	}
	defer enc.Close()

	pcm := make([]int16, audio.FrameSamples20m*2)
	outBuf := make([]byte, 4000)

	for {
		if ctx.Err() != nil {
			return
		}
		pkt, _, err := remoteTrack.ReadRTP()
		if err != nil {
			return
		}
		if len(pkt.Payload) == 0 {
			continue
		}
		lastActive.Store(time.Now().UnixNano())
		genBefore := flushedGen.Load()

		n, err := dec.Decode(pkt.Payload, pcm)
		if err != nil || n == 0 {
			continue
		}
		encLen, err := enc.Encode(pcm[:n], outBuf)
		if err != nil || encLen == 0 {
			continue
		}
		if flushedGen.Load() != genBefore {
			continue
		}
		sampleCopy := make([]byte, encLen)
		copy(sampleCopy, outBuf[:encLen])
		_ = agentTrack.WriteSample(media.Sample{
			Data:     sampleCopy,
			Duration: 20 * time.Millisecond,
		}, nil)
	}
}
