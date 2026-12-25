// Package conversation implements the multi-turn voice pipeline:
// uplink (bounded channel -> Opus decode -> 16kHz soxr -> VAD/barge-in -> STT),
// serialized session state machine (listening / thinking / speaking, strictly increasing turn_seq),
// turn orchestration (STT -> short-term memory + rolling summary -> LLM SSE -> sentence split & clean -> bounded-concurrency ordered TTS),
// downlink (48kHz soxr -> 20ms audio.Pacer -> LiveKit Opus track) with turn-version late-drop,
// interrupted-turn memory semantics, TTS-failure text fallback, DataChannel events, and latency metrics.
package conversation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lkproto "github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/feixiao/Dolores/internal/audio"
	"github.com/feixiao/Dolores/internal/config"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/embedding"
	"github.com/feixiao/Dolores/internal/provider/httpx"
	"github.com/feixiao/Dolores/internal/provider/llm"
	"github.com/feixiao/Dolores/internal/provider/stt"
	"github.com/feixiao/Dolores/internal/provider/tts"
)

const (
	sttSampleRate         = 16000
	sttFrameSamples20ms   = 320 // 20ms @ 16kHz
	defaultTTSSampleRate  = 24000
	defaultUplinkQueueCap = 64
	defaultBargeInMinRMS  = 0.03
)

const (
	stateCodeListening int32 = iota
	stateCodeThinking
	stateCodeSpeaking
)

// EventSink receives structured DataChannel control/status envelopes emitted by Pipeline.
type EventSink func(env livekit.Envelope)

// TurnMetrics captures end-to-end and per-stage latency and guardrail counters for a turn.
type TurnMetrics struct {
	TurnID               int
	TurnVersion          uint64
	Transcript           string
	ResponseText         string
	SpokenText           string
	Interrupted          bool
	SpeechEndAt          time.Time
	EndpointFiredAt      time.Time
	STTFinalAt           time.Time
	LLMFirstClauseAt     time.Time
	TTSFirstByteAt       time.Time
	FirstAudioAt         time.Time
	CompletedAt          time.Time
	STTLatency           time.Duration // EndpointFiredAt -> STTFinalAt
	LLMFirstClauseLat    time.Duration // STTFinalAt -> LLMFirstClauseAt
	TTSFirstByteLat      time.Duration // LLMFirstClauseAt -> TTSFirstByteAt
	FirstAudioLatency    time.Duration // SpeechEndAt (or turn start) -> FirstAudioAt
	TotalLatency         time.Duration
	SentencesSynthesized int
	SentencesFailed      int
	TTSFallback          bool
	DroppedUplinkFrames  int64
	DroppedLateChunks    int64
	LLMUsage             llm.Usage
}

// PipelineConfig carries all settings and optional injected dependencies for a Pipeline.
type PipelineConfig struct {
	AccountID  string
	SessionID  string
	RoomName   string
	LiveKitURL string
	AgentToken string

	SampleRate           int           // WebRTC Opus sample rate (default 48000)
	Channels             int           // mono (default 1)
	FrameDuration        time.Duration // pacer frame interval (default 20ms)
	VADSilenceThreshold  time.Duration // trailing silence before endpointing (default 500ms)
	BargeInDuration      time.Duration // continuous speech during playback to confirm barge-in (default 300ms)
	BargeInMinRMS        float64       // minimum RMS energy gate during playback barge-in (default 0.03)
	MaxUtteranceDuration time.Duration // max speech duration per utterance (default 60s)
	UplinkQueueCap       int           // bounded uplink packet queue (default 64)
	IdleTimeout          time.Duration // session idle timeout (default 5m)

	MaxLLMTokens      int    // guardrail (default 1024)
	MaxTTSChars       int    // guardrail (default 2000)
	MaxTTSConcurrency int    // bounded TTS concurrency per turn (default 3)
	SystemPrompt      string // optional system prompt

	// Short-term & long-term memory settings
	ShortTermTokenBudget   int
	SummaryHighWatermark   float64
	SummaryLowWatermark    float64
	LongTermTopK           int
	LongTermMinSimilarity  float64
	FactExtractEveryNTurns int               // async fact extraction cadence (default 4)
	SummaryLLM             *llm.Config       // optional dedicated LLM for background rolling summary
	Embedding              *embedding.Config // optional embedding provider for pgvector retrieval

	STT stt.Config
	LLM llm.Config
	TTS tts.Config

	// Optional injected dependencies (primarily for testing and server wiring).
	Store            memory.Store
	LongTerm         *memory.LongTermManager
	STTClient        stt.Transcriber
	LLMClient        llm.Client
	SummaryLLMClient llm.Client
	EmbeddingClient  embedding.Client
	TTSClient        tts.Client
	VAD              audio.VAD
	FrameWriter      audio.FrameWriter
	EventSink        EventSink
	Metrics          *observability.Metrics
	OnMetrics        func(TurnMetrics)

	Logger *slog.Logger
	Ready  func()
}

// PipelineConfigFromAppConfig builds a PipelineConfig from the application YAML config.
func PipelineConfigFromAppConfig(cfg *config.Config) (PipelineConfig, error) {
	if cfg == nil {
		return PipelineConfig{}, errors.New("pipeline: app config is nil")
	}
	if cfg.Providers.STT == nil || cfg.Providers.LLM == nil || cfg.Providers.TTS == nil {
		return PipelineConfig{}, errors.New("pipeline: providers.stt, providers.llm, and providers.tts are required when session.echo_mode is false")
	}

	sttCfg := cfg.Providers.STT
	llmCfg := cfg.Providers.LLM
	ttsCfg := cfg.Providers.TTS

	pcfg := PipelineConfig{
		SampleRate:           cfg.Audio.SampleRate,
		Channels:             cfg.Audio.Channels,
		FrameDuration:        cfg.Audio.FrameDuration,
		VADSilenceThreshold:  cfg.Audio.VADSilenceThreshold,
		BargeInDuration:      cfg.Audio.BargeInDuration,
		MaxUtteranceDuration: cfg.Audio.MaxUtteranceDuration,
		IdleTimeout:          cfg.Session.IdleTimeout,
		MaxLLMTokens:         cfg.Guardrails.MaxLLMTokens,
		MaxTTSChars:          cfg.Guardrails.MaxTTSChars,
		MaxTTSConcurrency:    cfg.Guardrails.MaxProviderConcurrencyPerSes,
		ShortTermTokenBudget:  cfg.Memory.ShortTermTokenBudget,
		SummaryHighWatermark:  cfg.Memory.SummaryHighWatermark,
		SummaryLowWatermark:   cfg.Memory.SummaryLowWatermark,
		LongTermTopK:          cfg.Memory.LongTermTopK,
		LongTermMinSimilarity: cfg.Memory.LongTermMinSimilarity,
		STT: stt.Config{
			Provider:             sttCfg.Kind,
			Endpoint:             sttCfg.Endpoint,
			APIKey:               sttCfg.APIKey,
			Model:                sttCfg.Model,
			Language:             sttCfg.Language,
			SampleRate:           sttCfg.SampleRate,
			ConnectTimeout:       sttCfg.ConnectTimeout,
			FirstByteTimeout:     sttCfg.FirstByteTimeout,
			RequestTimeout:       sttCfg.RequestTimeout,
			MaxResponseBytes:     sttCfg.MaxResponseBytes,
			MaxUtteranceDuration: cfg.Audio.MaxUtteranceDuration,
			Extra:                sttCfg.Extra,
		},
		LLM: llm.Config{
			Provider:         llmCfg.Kind,
			Endpoint:         llmCfg.Endpoint,
			APIKey:           llmCfg.APIKey,
			Model:            llmCfg.Model,
			ConnectTimeout:   llmCfg.ConnectTimeout,
			FirstByteTimeout: llmCfg.FirstByteTimeout,
			RequestTimeout:   llmCfg.RequestTimeout,
			MaxResponseBytes: llmCfg.MaxResponseBytes,
			Extra:            llmCfg.Extra,
		},
		TTS: tts.Config{
			Provider:         ttsCfg.Kind,
			Endpoint:         ttsCfg.Endpoint,
			APIKey:           ttsCfg.APIKey,
			Model:            ttsCfg.Model,
			Voice:            ttsCfg.Voice,
			SampleRate:       ttsCfg.SampleRate,
			Format:           ttsCfg.AudioFormat,
			ConnectTimeout:   ttsCfg.ConnectTimeout,
			FirstByteTimeout: ttsCfg.FirstByteTimeout,
			RequestTimeout:   ttsCfg.RequestTimeout,
			MaxResponseBytes: ttsCfg.MaxResponseBytes,
			Extra:            ttsCfg.Extra,
		},
	}

	if cfg.Providers.SummaryLLM != nil {
		s := cfg.Providers.SummaryLLM
		pcfg.SummaryLLM = &llm.Config{
			Provider:         s.Kind,
			Endpoint:         s.Endpoint,
			APIKey:           s.APIKey,
			Model:            s.Model,
			ConnectTimeout:   s.ConnectTimeout,
			FirstByteTimeout: s.FirstByteTimeout,
			RequestTimeout:   s.RequestTimeout,
			MaxResponseBytes: s.MaxResponseBytes,
			Extra:            s.Extra,
		}
	}

	if cfg.Providers.Embedding != nil {
		e := cfg.Providers.Embedding
		pcfg.Embedding = &embedding.Config{
			Provider:         e.Kind,
			Endpoint:         e.Endpoint,
			APIKey:           e.APIKey,
			Model:            e.Model,
			ConnectTimeout:   e.ConnectTimeout,
			FirstByteTimeout: e.FirstByteTimeout,
			RequestTimeout:   e.RequestTimeout,
			MaxResponseBytes: e.MaxResponseBytes,
			Extra:            e.Extra,
		}
	}

	return pcfg, nil
}

// Pipeline orchestrates uplink audio capture/endpointing/barge-in, serialized multi-turn
// STT -> short-term memory -> LLM -> ordered TTS streaming, 20ms paced Opus downlink,
// turn-version late-drop, interrupted memory semantics, TTS text fallback, and DataChannel events.
type Pipeline struct {
	cfg PipelineConfig

	stt       stt.Transcriber
	llm       llm.Client
	tts       tts.Client
	vadMu     sync.Mutex
	vad       audio.VAD
	pacer     *audio.Pacer
	cleaner   *TextCleaner
	shortTerm *memory.ShortTermContext
	longTerm  *memory.LongTermManager
	store     memory.Store
	metrics   *observability.Metrics
	logger    *slog.Logger

	accountID   string
	sessionID   string
	state       atomic.Int32
	turnID      atomic.Int32
	turnVersion atomic.Uint64
	eventSeq    atomic.Int32
	lastAct     atomic.Int64
	dropped     atomic.Int64
	lateDropped atomic.Int64

	turnMu     sync.Mutex
	turnCancel context.CancelFunc

	// Serialize turn execution strictly on one goroutine per session.
	serialTurnMu sync.Mutex

	eventMu   sync.Mutex
	eventSink EventSink

	lastMetricsMu sync.Mutex
	lastMetrics   TurnMetrics

	bgWG sync.WaitGroup
}

// NewPipeline constructs a Pipeline without connecting to LiveKit.
// Call ProcessTurn / FeedPCM16k directly in tests, or use NewPipelineWorker for LiveKit rooms.
func NewPipeline(cfg PipelineConfig) (*Pipeline, error) {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = audio.SampleRate48k
	}
	if cfg.Channels <= 0 {
		cfg.Channels = audio.ChannelsMono
	}
	if cfg.FrameDuration <= 0 {
		cfg.FrameDuration = 20 * time.Millisecond
	}
	if cfg.VADSilenceThreshold <= 0 {
		cfg.VADSilenceThreshold = 500 * time.Millisecond
	}
	if cfg.BargeInDuration <= 0 {
		cfg.BargeInDuration = 300 * time.Millisecond
	}
	if cfg.BargeInMinRMS <= 0 {
		cfg.BargeInMinRMS = defaultBargeInMinRMS
	}
	if cfg.MaxUtteranceDuration <= 0 {
		cfg.MaxUtteranceDuration = 60 * time.Second
	}
	if cfg.UplinkQueueCap <= 0 {
		cfg.UplinkQueueCap = defaultUplinkQueueCap
	}
	if cfg.MaxLLMTokens <= 0 {
		cfg.MaxLLMTokens = 1024
	}
	if cfg.MaxTTSChars <= 0 {
		cfg.MaxTTSChars = 2000
	}
	if cfg.MaxTTSConcurrency <= 0 {
		cfg.MaxTTSConcurrency = 3
	}
	if cfg.FactExtractEveryNTurns <= 0 {
		cfg.FactExtractEveryNTurns = 4
	}
	if cfg.SessionID == "" {
		cfg.SessionID = "session-default"
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	p := &Pipeline{
		cfg:       cfg,
		cleaner:   NewTextCleaner(),
		store:     cfg.Store,
		metrics:   cfg.Metrics,
		logger:    logger,
		accountID: cfg.AccountID,
		sessionID: cfg.SessionID,
		eventSink: cfg.EventSink,
	}
	p.state.Store(stateCodeListening)
	p.lastAct.Store(time.Now().UnixNano())

	// Wire STT
	if cfg.STTClient != nil {
		p.stt = cfg.STTClient
	} else {
		sttCfg := cfg.STT
		if sttCfg.OnPartial == nil {
			sttCfg.OnPartial = func(text string, final bool) {
				if !final && text != "" {
					p.emitEvent(livekit.EventTranscriptUser, livekit.TranscriptUserPayload{
						Text:  text,
						Final: false,
					})
				}
			}
		}
		if sttCfg.MaxUtteranceDuration <= 0 {
			sttCfg.MaxUtteranceDuration = cfg.MaxUtteranceDuration
		}
		if sttCfg.Metrics == nil {
			sttCfg.Metrics = cfg.Metrics
		}
		sttClient, err := stt.New(sttCfg)
		if err != nil {
			return nil, fmt.Errorf("init stt: %w", err)
		}
		p.stt = sttClient
	}

	// Wire LLM
	if cfg.LLMClient != nil {
		p.llm = cfg.LLMClient
	} else {
		llmCfg := cfg.LLM
		if llmCfg.Metrics == nil {
			llmCfg.Metrics = cfg.Metrics
		}
		llmClient, err := llm.New(llmCfg)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("init llm: %w", err)
		}
		p.llm = llmClient
	}

	// Wire optional dedicated SummaryLLM (falls back to main LLM for rolling summary)
	sumClient := cfg.SummaryLLMClient
	sumModel := cfg.LLM.Model
	if sumClient == nil && cfg.SummaryLLM != nil {
		var err error
		sumCfg := *cfg.SummaryLLM
		if sumCfg.Metrics == nil {
			sumCfg.Metrics = cfg.Metrics
		}
		sumClient, err = llm.New(sumCfg)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("init summary_llm: %w", err)
		}
		sumModel = cfg.SummaryLLM.Model
	}
	if sumClient == nil {
		sumClient = p.llm
	}

	p.shortTerm = memory.NewShortTermContext(memory.ShortTermConfig{
		AccountID:     cfg.AccountID,
		SessionID:     cfg.SessionID,
		SystemPrompt:  cfg.SystemPrompt,
		TokenBudget:   cfg.ShortTermTokenBudget,
		HighWatermark: cfg.SummaryHighWatermark,
		LowWatermark:  cfg.SummaryLowWatermark,
		Summarizer:    memory.NewLLMSummarizer(sumClient, sumModel),
	})

	// Wire LongTermManager when Store is present
	if cfg.LongTerm != nil {
		p.longTerm = cfg.LongTerm
	} else if p.store != nil {
		embClient := cfg.EmbeddingClient
		if embClient == nil && cfg.Embedding != nil {
			embCfg := *cfg.Embedding
			if embCfg.Metrics == nil {
				embCfg.Metrics = cfg.Metrics
			}
			ec, err := embedding.New(embCfg)
			if err != nil {
				logger.Warn("init embedding provider failed; long-term retrieval will degrade to recency/confidence", "err", err)
			} else {
				embClient = ec
			}
		}
		p.longTerm = memory.NewLongTermManager(memory.LongTermConfig{
			Store:         p.store,
			LLM:           sumClient,
			LLMModel:      sumModel,
			Embedding:     embClient,
			TopK:          cfg.LongTermTopK,
			MinSimilarity: cfg.LongTermMinSimilarity,
			Logger:        logger,
			Metrics:       cfg.Metrics,
		})
	}

	// Resume prior turns & summary from store when available
	if p.store != nil && p.accountID != "" && p.sessionID != "" {
		loadCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		turns, tErr := p.store.ListTurns(loadCtx, p.accountID, p.sessionID)
		sum, sErr := p.store.GetSummary(loadCtx, p.accountID, p.sessionID)
		cancel()
		if tErr == nil {
			if sErr != nil {
				sum = nil
			}
			p.shortTerm.Load(turns, sum)
		}
	}

	// Wire TTS
	if cfg.TTSClient != nil {
		p.tts = cfg.TTSClient
	} else {
		ttsCfg := cfg.TTS
		if ttsCfg.Metrics == nil {
			ttsCfg.Metrics = cfg.Metrics
		}
		ttsClient, err := tts.New(ttsCfg)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("init tts: %w", err)
		}
		p.tts = ttsClient
	}

	// Wire VAD
	if cfg.VAD != nil {
		p.vad = cfg.VAD
	} else {
		v, err := audio.NewWebRTCVAD(audio.VADModeListening, 0)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("init vad: %w", err)
		}
		p.vad = v
	}

	// Wire Pacer if FrameWriter is provided
	if cfg.FrameWriter != nil {
		pacer, err := audio.NewPacer(cfg.FrameWriter, audio.PacerConfig{
			FrameDuration: cfg.FrameDuration,
			SampleRate:    cfg.SampleRate,
			Channels:      cfg.Channels,
		})
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("init pacer: %w", err)
		}
		p.pacer = pacer
	}

	return p, nil
}

// Close releases STT, VAD, and Pacer resources, cancels any in-flight turn, and waits for background summary tasks.
func (p *Pipeline) Close() {
	p.CancelTurn("shutdown")
	p.bgWG.Wait()
	p.metrics.ClearSessionTasks(p.sessionID)
	if p.pacer != nil {
		p.pacer.Close()
		p.pacer = nil
	}
	p.vadMu.Lock()
	if p.vad != nil {
		p.vad.Close()
		p.vad = nil
	}
	p.vadMu.Unlock()
	if p.stt != nil {
		_ = p.stt.Close()
		p.stt = nil
	}
}

// State returns the current session state ("listening", "thinking", or "speaking").
func (p *Pipeline) State() string {
	switch p.state.Load() {
	case stateCodeThinking:
		return livekit.StateThinking
	case stateCodeSpeaking:
		return livekit.StateSpeaking
	default:
		return livekit.StateListening
	}
}

// TurnVersion returns the current monotonic turn version used for late-drop checks.
func (p *Pipeline) TurnVersion() uint64 {
	return p.turnVersion.Load()
}

// ShortTerm returns the session's ShortTermContext (for inspection/testing).
func (p *Pipeline) ShortTerm() *memory.ShortTermContext {
	return p.shortTerm
}

// DroppedUplinkFrames returns the number of uplink Opus packets dropped due to backpressure.
func (p *Pipeline) DroppedUplinkFrames() int64 {
	return p.dropped.Load()
}

// DroppedLateChunks returns the number of stale TTS/downlink chunks dropped after turn version bump.
func (p *Pipeline) DroppedLateChunks() int64 {
	return p.lateDropped.Load()
}

// LastActiveAt returns the timestamp of the most recent speech, turn, or control activity.
func (p *Pipeline) LastActiveAt() time.Time {
	return time.Unix(0, p.lastAct.Load())
}

// IsIdleTimedOut reports whether no speech or control activity occurred within IdleTimeout.
func (p *Pipeline) IsIdleTimedOut(now time.Time) bool {
	if p.cfg.IdleTimeout <= 0 {
		return false
	}
	return now.Sub(p.LastActiveAt()) >= p.cfg.IdleTimeout
}

// LastMetrics returns the metrics recorded for the most recently executed turn.
func (p *Pipeline) LastMetrics() TurnMetrics {
	p.lastMetricsMu.Lock()
	defer p.lastMetricsMu.Unlock()
	return p.lastMetrics
}

func (p *Pipeline) setState(next string) {
	var code int32
	switch next {
	case livekit.StateThinking:
		code = stateCodeThinking
	case livekit.StateSpeaking:
		code = stateCodeSpeaking
	default:
		code = stateCodeListening
		next = livekit.StateListening
	}
	prev := p.state.Swap(code)

	// Adjust VAD threshold dynamically: raise during playback to prevent self-barge-in.
	p.vadMu.Lock()
	if p.vad != nil {
		if code == stateCodeSpeaking {
			_ = p.vad.SetMode(audio.VADModeBargeIn)
			if wv, ok := p.vad.(*audio.WebRTCVAD); ok {
				wv.SetMinRMS(p.cfg.BargeInMinRMS)
			}
		} else if prev == stateCodeSpeaking {
			_ = p.vad.SetMode(audio.VADModeListening)
			if wv, ok := p.vad.(*audio.WebRTCVAD); ok {
				wv.SetMinRMS(0)
			}
		}
	}
	p.vadMu.Unlock()

	if prev != code {
		p.emitEvent(livekit.EventStateChanged, livekit.StateChangedPayload{State: next})
	}
}

// CancelTurn bumps turnVersion (dropping any late chunks), cancels the active turn,
// flushes the pacer, and emits playback.flush + listening.
func (p *Pipeline) CancelTurn(reason string) {
	p.turnVersion.Add(1)

	p.turnMu.Lock()
	cancel := p.turnCancel
	p.turnCancel = nil
	p.turnMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if p.pacer != nil {
		p.pacer.Flush()
	}
	if reason != "shutdown" {
		p.emitEvent(livekit.EventPlaybackFlush, livekit.PlaybackFlushPayload{Reason: reason})
		p.setState(livekit.StateListening)
	}
}

// ResetSession cancels any in-flight turn, flushes playback, and clears short-term memory.
func (p *Pipeline) ResetSession() {
	p.shortTerm.Reset()
	p.CancelTurn("session_reset")
}

func (p *Pipeline) emitEvent(typ livekit.EventType, payload any) {
	p.eventMu.Lock()
	sink := p.eventSink
	p.eventMu.Unlock()
	if sink == nil {
		return
	}
	seq := int(p.eventSeq.Add(1))
	env, err := livekit.NewEnvelope(typ, p.sessionID, int(p.turnID.Load()), seq, payload)
	if err != nil {
		return
	}
	sink(env)
}

type ttsChunk struct {
	version    uint64
	pcm        []byte
	sampleRate int
	channels   int
	err        error
}

type ttsJob struct {
	version uint64
	index   int
	text    string
	chunks  chan ttsChunk
}

// ProcessTurn executes a single serialized conversation turn:
// transcript -> short-term memory -> LLM SSE -> sentence split & clean ->
// bounded-concurrency ordered TTS -> 48kHz resample -> 20ms paced Opus downlink.
// Late chunks from superseded turn versions are discarded, and interrupted turns record
// only sentences actually sent to the client.
func (p *Pipeline) ProcessTurn(ctx context.Context, transcript string, speechEndAt time.Time, sttFinalAt time.Time) (TurnMetrics, error) {
	transcript = strings.TrimSpace(transcript)
	if transcript == "" {
		return TurnMetrics{}, nil
	}

	// Strictly serialize turns within a session.
	p.serialTurnMu.Lock()
	defer p.serialTurnMu.Unlock()

	p.metrics.AddSessionTask(p.sessionID, 1)
	defer p.metrics.AddSessionTask(p.sessionID, -1)

	turnStart := time.Now()
	if speechEndAt.IsZero() {
		speechEndAt = turnStart
	}
	if sttFinalAt.IsZero() {
		sttFinalAt = turnStart
	}

	turnSeq := p.shortTerm.NextTurnSeq()
	p.turnID.Store(int32(turnSeq))
	ver := p.turnVersion.Add(1)
	p.lastAct.Store(turnStart.UnixNano())

	turnCtx, cancel := context.WithCancel(ctx)
	p.turnMu.Lock()
	if p.turnCancel != nil {
		p.turnCancel()
	}
	p.turnCancel = cancel
	p.turnMu.Unlock()
	defer func() {
		cancel()
		p.turnMu.Lock()
		p.turnCancel = nil
		p.turnMu.Unlock()
	}()

	if p.pacer != nil {
		p.pacer.ResetTurn()
	}

	// Record user turn into short-term memory and optional persistent store
	userTurn := p.shortTerm.RecordUserTurn(turnSeq, transcript)
	if p.store != nil && p.accountID != "" {
		_ = p.store.AppendTurn(ctx, userTurn)
	}

	metrics := TurnMetrics{
		TurnID:              turnSeq,
		TurnVersion:         ver,
		Transcript:          transcript,
		SpeechEndAt:         speechEndAt,
		STTFinalAt:          sttFinalAt,
		DroppedUplinkFrames: p.dropped.Load(),
	}

	p.emitEvent(livekit.EventTranscriptUser, livekit.TranscriptUserPayload{
		Text:  transcript,
		Final: true,
	})
	p.setState(livekit.StateThinking)

	// Build chat messages from short-term context + retrieved long-term facts (degrading gracefully on error).
	msgs := p.shortTerm.BuildMessages("")
	if p.longTerm != nil && p.accountID != "" {
		if facts := p.longTerm.Retrieve(turnCtx, p.accountID, transcript); len(facts) > 0 {
			if block := memory.FormatFactsForPrompt(facts); block != "" {
				msgs = append([]llm.ChatMessage{{Role: "system", Content: block}}, msgs...)
			}
		}
	}
	req := &llm.ChatRequest{
		Messages:  msgs,
		Model:     p.cfg.LLM.Model,
		Stream:    true,
		MaxTokens: p.cfg.MaxLLMTokens,
	}

	maxConc := p.cfg.MaxTTSConcurrency
	sem := make(chan struct{}, maxConc)
	orderedJobs := make(chan *ttsJob, maxConc*4+8)

	var (
		ttsWG            sync.WaitGroup
		downlinkDone     = make(chan struct{})
		metricsMu        sync.Mutex
		firstAudioMarked atomic.Bool
		firstTTSMarked   atomic.Bool
		sentenceSeq      int
		ttsCharsUsed     int
	)

	// Single ordered downlink consumer: reads TTS jobs strictly in sentence order 0, 1, 2...
	go func() {
		defer close(downlinkDone)
		var (
			rsUp       audio.Resampler
			rsInRate   int
			pcmInt16   []int16
			speakingOn bool
		)
		defer func() {
			if rsUp != nil {
				rsUp.Close()
			}
		}()

		for job := range orderedJobs {
			if job.version != p.turnVersion.Load() {
				p.addLateDropped(1)
				for range job.chunks {
					p.addLateDropped(1)
				}
				continue
			}

			jobFailed := false
			for chunk := range job.chunks {
				// Late-drop check: discard any chunk from a superseded turn version
				if chunk.version != p.turnVersion.Load() || turnCtx.Err() != nil {
					p.addLateDropped(1)
					continue
				}
				if chunk.err != nil {
					jobFailed = true
					if errors.Is(chunk.err, context.Canceled) || errors.Is(chunk.err, httpx.ErrCanceled) {
						continue
					}
					p.logger.Warn("tts synthesis failed, falling back to text",
						"session_id", p.sessionID,
						"turn_id", turnSeq,
						"sentence_idx", job.index,
						"err", httpx.SanitizeString(chunk.err.Error()),
					)
					metricsMu.Lock()
					metrics.SentencesFailed++
					metrics.TTSFallback = true
					metricsMu.Unlock()
					p.emitEvent(livekit.EventError, livekit.ErrorPayload{
						Code:      "tts_failed",
						Message:   "TTS synthesis failed; response delivered as text",
						Retryable: httpx.IsRetryable(chunk.err),
					})
					continue
				}

				if len(chunk.pcm) < 2 {
					continue
				}

				if firstTTSMarked.CompareAndSwap(false, true) {
					now := time.Now()
					metricsMu.Lock()
					metrics.TTSFirstByteAt = now
					if !metrics.LLMFirstClauseAt.IsZero() {
						metrics.TTSFirstByteLat = now.Sub(metrics.LLMFirstClauseAt)
					}
					metricsMu.Unlock()
				}

				inRate := chunk.sampleRate
				if inRate <= 0 {
					inRate = defaultTTSSampleRate
				}
				if rsUp == nil || rsInRate != inRate {
					if rsUp != nil {
						rsUp.Close()
					}
					var err error
					rsUp, err = audio.NewSoxrResampler(inRate, p.cfg.SampleRate)
					if err != nil {
						p.logger.Error("create downlink resampler failed", "in_rate", inRate, "err", err)
						jobFailed = true
						continue
					}
					rsInRate = inRate
				}

				pcmInt16 = audio.BytesToInt16LE(chunk.pcm, pcmInt16)
				pcm48k, err := rsUp.Process(pcmInt16)
				if err != nil || len(pcm48k) == 0 {
					continue
				}

				if p.turnVersion.Load() != ver || turnCtx.Err() != nil {
					p.addLateDropped(1)
					continue
				}

				if !speakingOn {
					speakingOn = true
					p.setState(livekit.StateSpeaking)
				}
				if firstAudioMarked.CompareAndSwap(false, true) {
					now := time.Now()
					metricsMu.Lock()
					metrics.FirstAudioAt = now
					metrics.FirstAudioLatency = now.Sub(speechEndAt)
					metricsMu.Unlock()
				}

				if p.pacer != nil {
					if err := p.pacer.WriteSentence(turnCtx, job.index, job.text, pcm48k); err != nil {
						return
					}
				}
			}

			if !jobFailed && turnCtx.Err() == nil && p.turnVersion.Load() == ver {
				if p.pacer != nil {
					if err := p.pacer.FinishSentence(turnCtx, job.index, job.text); err != nil {
						return
					}
				}
				metricsMu.Lock()
				metrics.SentencesSynthesized++
				metricsMu.Unlock()
			}
			if rsUp != nil {
				_ = rsUp.Reset()
			}
		}
	}()

	dispatchSentence := func(rawSentence string) error {
		rawSentence = strings.TrimSpace(rawSentence)
		if rawSentence == "" {
			return nil
		}
		if p.turnVersion.Load() != ver || turnCtx.Err() != nil {
			return context.Canceled
		}
		// Always deliver assistant text (acts as real-time caption & TTS-failure fallback).
		p.emitEvent(livekit.EventAssistantText, livekit.AssistantTextPayload{
			Text:  rawSentence,
			Final: false,
		})

		cleaned := p.cleaner.Clean(rawSentence)
		if cleaned == "" {
			return nil
		}

		// Enforce MaxTTSChars guardrail
		remaining := p.cfg.MaxTTSChars - ttsCharsUsed
		if remaining <= 0 {
			return nil
		}
		runes := []rune(cleaned)
		if len(runes) > remaining {
			cleaned = string(runes[:remaining])
		}
		ttsCharsUsed += len([]rune(cleaned))

		idx := sentenceSeq
		sentenceSeq++

		if idx == 0 {
			now := time.Now()
			metricsMu.Lock()
			metrics.LLMFirstClauseAt = now
			metrics.LLMFirstClauseLat = now.Sub(sttFinalAt)
			metricsMu.Unlock()
		}

		select {
		case sem <- struct{}{}:
		case <-turnCtx.Done():
			return turnCtx.Err()
		}

		job := &ttsJob{
			version: ver,
			index:   idx,
			text:    cleaned,
			chunks:  make(chan ttsChunk, 16),
		}

		select {
		case orderedJobs <- job:
		case <-turnCtx.Done():
			<-sem
			close(job.chunks)
			return turnCtx.Err()
		}

		ttsWG.Add(1)
		go func(j *ttsJob) {
			defer ttsWG.Done()
			defer func() { <-sem }()
			defer close(j.chunks)

			opts := &tts.SynthesizeOptions{
				Text:       j.text,
				Voice:      p.cfg.TTS.Voice,
				Model:      p.cfg.TTS.Model,
				SampleRate: p.cfg.TTS.SampleRate,
				Format:     p.cfg.TTS.Format,
			}

			_, err := p.tts.SynthesizeStream(turnCtx, opts, func(pcmChunk []byte, meta tts.AudioMeta) error {
				if p.turnVersion.Load() != j.version {
					p.addLateDropped(1)
					return context.Canceled
				}
				cp := make([]byte, len(pcmChunk))
				copy(cp, pcmChunk)
				sr := meta.SampleRate
				if sr <= 0 {
					sr = defaultTTSSampleRate
				}
				ch := meta.Channels
				if ch <= 0 {
					ch = 1
				}
				select {
				case j.chunks <- ttsChunk{version: j.version, pcm: cp, sampleRate: sr, channels: ch}:
					return nil
				case <-turnCtx.Done():
					return turnCtx.Err()
				}
			})
			if err != nil {
				select {
				case j.chunks <- ttsChunk{version: j.version, err: err}:
				case <-turnCtx.Done():
				}
				return
			}
		}(job)

		return nil
	}

	splitter := NewSentenceSplitter(200)
	chatResp, llmErr := p.llm.Chat(turnCtx, req, func(delta string, final bool) error {
		if turnCtx.Err() != nil || p.turnVersion.Load() != ver {
			return context.Canceled
		}
		if delta != "" {
			for _, s := range splitter.Push(delta) {
				if err := dispatchSentence(s); err != nil {
					return err
				}
			}
		}
		if final {
			if rem := splitter.Flush(); rem != "" {
				if err := dispatchSentence(rem); err != nil {
					return err
				}
			}
		}
		return nil
	})

	// Signal no more sentences will arrive and wait for TTS + downlink to finish.
	close(orderedJobs)
	ttsWG.Wait()
	<-downlinkDone

	metrics.CompletedAt = time.Now()
	metrics.TotalLatency = metrics.CompletedAt.Sub(speechEndAt)
	metrics.DroppedLateChunks = p.lateDropped.Load()

	// Determine whether turn was interrupted (barge-in, manual cancel, or superseded turnVersion)
	interrupted := errors.Is(llmErr, context.Canceled) ||
		errors.Is(llmErr, httpx.ErrCanceled) ||
		turnCtx.Err() != nil ||
		p.turnVersion.Load() != ver

	if interrupted {
		metrics.Interrupted = true
		// Interrupted memory semantics: record ONLY sentences actually sent to the client.
		spoken := p.collectSpokenText()
		metrics.SpokenText = spoken
		if spoken != "" {
			asstTurn := p.shortTerm.RecordAssistantTurn(turnSeq, spoken, true)
			if p.store != nil && p.accountID != "" {
				_ = p.store.AppendTurn(context.Background(), asstTurn)
			}
		}
		p.setState(livekit.StateListening)
		p.recordMetrics(metrics)
		if llmErr == nil {
			llmErr = context.Canceled
		}
		return metrics, llmErr
	}

	if llmErr != nil {
		p.logger.Error("llm chat failed",
			"session_id", p.sessionID,
			"turn_id", turnSeq,
			"err", httpx.SanitizeString(llmErr.Error()),
		)
		p.emitEvent(livekit.EventError, livekit.ErrorPayload{
			Code:      "llm_failed",
			Message:   "LLM generation failed",
			Retryable: httpx.IsRetryable(llmErr),
		})
		p.setState(livekit.StateListening)
		p.recordMetrics(metrics)
		return metrics, llmErr
	}

	if chatResp != nil {
		metrics.ResponseText = chatResp.Content
		metrics.SpokenText = chatResp.Content
		metrics.LLMUsage = chatResp.Usage
		if chatResp.Usage.PromptTokens > 0 {
			p.shortTerm.CalibrateUsage(chatResp.Usage.PromptTokens, msgs)
		}
		if strings.TrimSpace(chatResp.Content) != "" {
			asstTurn := p.shortTerm.RecordAssistantTurn(turnSeq, chatResp.Content, false)
			if p.store != nil && p.accountID != "" {
				_ = p.store.AppendTurn(ctx, asstTurn)
			}
			p.emitEvent(livekit.EventAssistantText, livekit.AssistantTextPayload{
				Text:  chatResp.Content,
				Final: true,
			})
		}
	}

	// Trigger background rolling summary if short-term context reached high watermark (80%).
	if p.shortTerm.NeedsSummary() {
		p.bgWG.Add(1)
		p.metrics.AddSessionTask(p.sessionID, 1)
		go func() {
			defer p.bgWG.Done()
			defer p.metrics.AddSessionTask(p.sessionID, -1)
			sumCtx, sumCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer sumCancel()
			sum, err := p.shortTerm.Compact(sumCtx)
			if err != nil {
				p.logger.Warn("rolling summary failed", "session_id", p.sessionID, "err", httpx.SanitizeString(err.Error()))
				return
			}
			if sum != nil && p.store != nil && p.accountID != "" {
				_ = p.store.UpsertSummary(sumCtx, *sum)
			}
		}()
	}

	// Trigger async long-term fact extraction every N turns.
	if p.longTerm != nil && p.accountID != "" && turnSeq%p.cfg.FactExtractEveryNTurns == 0 {
		_, _, snapshotTurns := p.shortTerm.Snapshot()
		p.bgWG.Add(1)
		p.metrics.AddSessionTask(p.sessionID, 1)
		go func(turnsCopy []memory.Turn) {
			defer p.bgWG.Done()
			defer p.metrics.AddSessionTask(p.sessionID, -1)
			extCtx, extCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer extCancel()
			if _, err := p.longTerm.ExtractAndStore(extCtx, p.accountID, p.sessionID, turnsCopy); err != nil {
				p.logger.Warn("long-term fact extraction failed", "session_id", p.sessionID, "err", httpx.SanitizeString(err.Error()))
			}
		}(snapshotTurns)
	}

	p.setState(livekit.StateListening)
	p.lastAct.Store(time.Now().UnixNano())
	p.metrics.ObserveTurnLatencies(
		metrics.FirstAudioLatency,
		metrics.STTLatency,
		metrics.LLMFirstClauseLat,
		metrics.TTSFirstByteLat,
		metrics.TotalLatency,
	)
	p.recordMetrics(metrics)

	p.logger.Info("pipeline turn complete",
		"session_id", p.sessionID,
		"turn_id", turnSeq,
		"stt_ms", metrics.STTLatency.Milliseconds(),
		"llm_first_clause_ms", metrics.LLMFirstClauseLat.Milliseconds(),
		"tts_ttfb_ms", metrics.TTSFirstByteLat.Milliseconds(),
		"first_audio_ms", metrics.FirstAudioLatency.Milliseconds(),
		"total_ms", metrics.TotalLatency.Milliseconds(),
		"sentences_ok", metrics.SentencesSynthesized,
		"sentences_failed", metrics.SentencesFailed,
		"tts_fallback", metrics.TTSFallback,
		"dropped_uplink", metrics.DroppedUplinkFrames,
	)

	return metrics, nil
}

func (p *Pipeline) collectSpokenText() string {
	if p.pacer == nil {
		return ""
	}
	prog := p.pacer.Progress()
	var parts []string
	for _, sp := range prog {
		if sp.FramesSent > 0 && strings.TrimSpace(sp.Text) != "" {
			parts = append(parts, strings.TrimSpace(sp.Text))
		}
	}
	return strings.Join(parts, " ")
}

func (p *Pipeline) addDroppedUplink() {
	p.dropped.Add(1)
	p.metrics.AddDroppedUplinkFrames(1)
}

func (p *Pipeline) addLateDropped(n int64) {
	p.lateDropped.Add(n)
	p.metrics.AddDroppedLateChunks(n)
}

func (p *Pipeline) recordMetrics(m TurnMetrics) {
	p.lastMetricsMu.Lock()
	p.lastMetrics = m
	p.lastMetricsMu.Unlock()
	if p.cfg.OnMetrics != nil {
		p.cfg.OnMetrics(m)
	}
}

type turnJob struct {
	transcript  string
	speechEndAt time.Time
	endpointAt  time.Time
	sttFinalAt  time.Time
}

// FeedPCM16k runs VAD endpointing and playback barge-in detection over 20ms (320-sample)
// 16kHz mono PCM frames, streams speech frames to STT, and dispatches finalized utterances
// to a single serialized turn goroutine so barge-in can interrupt active playback in real time.
func (p *Pipeline) FeedPCM16k(ctx context.Context, frames <-chan []int16) error {
	var (
		inSpeech             bool
		pendingBargeInVerify bool
		speechFrames         int
		silenceFrames        int
		bargeInFrames        int
		bargeInBuf           [][]int16
		speechEndAt          time.Time
		silenceLimit         = max(1, int(p.cfg.VADSilenceThreshold/(20*time.Millisecond)))
		bargeInLimit         = max(1, int(p.cfg.BargeInDuration/(20*time.Millisecond)))
		maxSpeechLimit       = max(1, int(p.cfg.MaxUtteranceDuration/(20*time.Millisecond)))
	)

	turnCh := make(chan turnJob, 4)
	turnDone := make(chan struct{})
	go func() {
		defer close(turnDone)
		for job := range turnCh {
			m, _ := p.ProcessTurn(ctx, job.transcript, job.speechEndAt, job.sttFinalAt)
			m.EndpointFiredAt = job.endpointAt
			m.STTLatency = job.sttFinalAt.Sub(job.endpointAt)
			p.metrics.ObserveTurnLatencies(0, m.STTLatency, 0, 0, 0)
			p.recordMetrics(m)
		}
	}()
	defer func() {
		close(turnCh)
		<-turnDone
	}()

	finalizeAndDispatch := func(endpointAt time.Time) {
		if speechEndAt.IsZero() {
			speechEndAt = endpointAt
		}
		text, err := p.stt.Finalize(ctx)
		sttFinalAt := time.Now()
		wasBargeIn := pendingBargeInVerify
		pendingBargeInVerify = false
		inSpeech = false
		speechFrames = 0
		silenceFrames = 0

		if err != nil {
			if wasBargeIn {
				p.metrics.RecordFalseBargeIn()
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, httpx.ErrCanceled) {
				return
			}
			p.logger.Warn("stt finalize failed", "session_id", p.sessionID, "err", httpx.SanitizeString(err.Error()))
			p.emitEvent(livekit.EventError, livekit.ErrorPayload{
				Code:      "stt_failed",
				Message:   "speech transcription failed",
				Retryable: httpx.IsRetryable(err),
			})
			p.setState(livekit.StateListening)
			return
		}
		text = strings.TrimSpace(text)
		if text == "" {
			if wasBargeIn {
				p.metrics.RecordFalseBargeIn()
			}
			return
		}
		job := turnJob{
			transcript:  text,
			speechEndAt: speechEndAt,
			endpointAt:  endpointAt,
			sttFinalAt:  sttFinalAt,
		}
		speechEndAt = time.Time{}
		select {
		case turnCh <- job:
		case <-ctx.Done():
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case frame, ok := <-frames:
			if !ok {
				if inSpeech {
					finalizeAndDispatch(time.Now())
				}
				return nil
			}
			if len(frame) < sttFrameSamples20ms {
				continue
			}
			pcm := frame[:sttFrameSamples20ms]
			p.vadMu.Lock()
			var (
				isSpeech bool
				err      error
			)
			if p.vad != nil {
				isSpeech, err = p.vad.Process(sttSampleRate, pcm)
			}
			p.vadMu.Unlock()
			if err != nil {
				continue
			}

			// During speaking/thinking, require sustained speech >= BargeInDuration before interrupting.
			curState := p.state.Load()
			if curState == stateCodeSpeaking || curState == stateCodeThinking {
				if isSpeech && audio.FrameRMS(pcm) >= p.cfg.BargeInMinRMS {
					bargeInFrames++
					cp := make([]int16, len(pcm))
					copy(cp, pcm)
					bargeInBuf = append(bargeInBuf, cp)
					if bargeInFrames >= bargeInLimit {
						bargeStart := time.Now()
						p.CancelTurn("barge_in")
						p.metrics.RecordBargeIn(time.Since(bargeStart))
						pendingBargeInVerify = true
						// Flush buffered barge-in speech frames into STT as the start of the new utterance
						inSpeech = true
						silenceFrames = 0
						speechFrames = 0
						for _, bf := range bargeInBuf {
							speechFrames++
							speechEndAt = time.Now()
							_ = p.stt.Write(ctx, bf)
						}
						bargeInFrames = 0
						bargeInBuf = nil
					}
				} else {
					bargeInFrames = 0
					bargeInBuf = nil
				}
				continue
			}

			// Listening state: normal endpointing
			bargeInFrames = 0
			bargeInBuf = nil
			if isSpeech {
				p.lastAct.Store(time.Now().UnixNano())
				inSpeech = true
				silenceFrames = 0
				speechFrames++
				speechEndAt = time.Now()
				writeErr := p.stt.Write(ctx, pcm)
				if errors.Is(writeErr, stt.ErrMaxUtteranceReached) || speechFrames >= maxSpeechLimit {
					finalizeAndDispatch(time.Now())
				} else if writeErr != nil && !errors.Is(writeErr, context.Canceled) && !errors.Is(writeErr, httpx.ErrCanceled) {
					p.logger.Warn("stt write failed", "session_id", p.sessionID, "err", httpx.SanitizeString(writeErr.Error()))
					p.emitEvent(livekit.EventError, livekit.ErrorPayload{
						Code:      "stt_failed",
						Message:   "speech stream write failed",
						Retryable: httpx.IsRetryable(writeErr),
					})
					inSpeech = false
					speechFrames = 0
					silenceFrames = 0
				}
			} else if inSpeech {
				silenceFrames++
				_ = p.stt.Write(ctx, pcm)
				if silenceFrames >= silenceLimit {
					finalizeAndDispatch(time.Now())
				}
			}
		}
	}
}

// NewPipelineWorker creates a WorkerFunc backed by PipelineConfig for AgentManager.
func NewPipelineWorker(baseCfg PipelineConfig) WorkerFunc {
	return func(ctx context.Context, wc WorkerConfig) error {
		agentTrack, err := livekit.NewOpusSampleTrack()
		if err != nil {
			return fmt.Errorf("create agent opus track: %w", err)
		}

		pcfg := baseCfg
		pcfg.AccountID = wc.AccountID
		pcfg.SessionID = wc.SessionID
		pcfg.RoomName = wc.RoomName
		pcfg.LiveKitURL = wc.LiveKitURL
		pcfg.AgentToken = wc.AgentToken
		if wc.IdleTimeout > 0 {
			pcfg.IdleTimeout = wc.IdleTimeout
		}
		if wc.Logger != nil {
			pcfg.Logger = wc.Logger
		}
		pcfg.Ready = wc.Ready
		pcfg.FrameWriter = func(opus []byte, dur time.Duration) error {
			return agentTrack.WriteSample(media.Sample{
				Data:     opus,
				Duration: dur,
			}, nil)
		}

		var (
			room      *lksdk.Room
			publishMu sync.Mutex
			workerWG  sync.WaitGroup
		)

		pcfg.EventSink = func(env livekit.Envelope) {
			if room == nil || room.LocalParticipant == nil {
				return
			}
			publishMu.Lock()
			defer publishMu.Unlock()
			if err := livekit.PublishReliableEvent(room.LocalParticipant, env); err != nil && pcfg.Logger != nil {
				pcfg.Logger.Debug("publish event failed", "type", env.Type, "err", err)
			}
		}

		pipeline, err := NewPipeline(pcfg)
		if err != nil {
			return fmt.Errorf("pipeline init: %w", err)
		}
		defer pipeline.Close()

		cb := &lksdk.RoomCallback{
			ParticipantCallback: lksdk.ParticipantCallback{
				OnTrackSubscribed: func(track *webrtc.TrackRemote, pub *lksdk.RemoteTrackPublication, rp *lksdk.RemoteParticipant) {
					if track.Kind() != webrtc.RTPCodecTypeAudio {
						return
					}
					if _, err := livekit.VerifyUserParticipant(rp.Identity(), rp.Metadata(), wc.AccountID, wc.SessionID); err != nil {
						if pcfg.Logger != nil {
							pcfg.Logger.Warn("ignoring track from unverified participant", "identity", rp.Identity(), "err", err)
						}
						return
					}
					pipeline.lastAct.Store(time.Now().UnixNano())
					pipeline.emitEvent(livekit.EventStateChanged, livekit.StateChangedPayload{State: livekit.StateListening})

					workerWG.Add(1)
					go func() {
						defer workerWG.Done()
						pipeline.runUplinkTrack(ctx, track)
					}()
				},
				OnDataPacket: func(pkt lksdk.DataPacket, params lksdk.DataReceiveParams) {
					if params.SenderIdentity != "" && params.SenderIdentity != livekit.UserIdentity(wc.AccountID) {
						return
					}
					env, err := livekit.DecodeDataPacket(pkt)
					if err != nil || env.SessionID != wc.SessionID {
						return
					}
					pipeline.lastAct.Store(time.Now().UnixNano())
					switch env.Type {
					case livekit.EventResponseCancel:
						pipeline.CancelTurn("user_cancel")
					case livekit.EventSessionReset:
						pipeline.ResetSession()
					}
				},
			},
		}

		room, err = lksdk.ConnectToRoomWithToken(wc.LiveKitURL, wc.AgentToken, cb)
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

		if wc.Ready != nil {
			wc.Ready()
		}

		idleTimeout := pcfg.IdleTimeout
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
				last := time.Unix(0, pipeline.lastAct.Load())
				if time.Since(last) >= idleTimeout {
					if pcfg.Logger != nil {
						pcfg.Logger.Info("pipeline idle timeout reached", "idle_for", time.Since(last))
					}
					return nil
				}
			}
		}
	}
}

// runUplinkTrack reads RTP Opus packets without blocking the WebRTC read loop (dropping frames
// when the bounded queue fills), decodes to 48kHz PCM, resamples to 16kHz, and feeds FeedPCM16k.
func (p *Pipeline) runUplinkTrack(ctx context.Context, remoteTrack *webrtc.TrackRemote) {
	pktCh := make(chan []byte, p.cfg.UplinkQueueCap)
	frameCh := make(chan []int16, p.cfg.UplinkQueueCap)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = p.FeedPCM16k(ctx, frameCh)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(frameCh)

		dec, err := audio.NewOpusDecoder(p.cfg.SampleRate, p.cfg.Channels)
		if err != nil {
			p.logger.Error("create opus decoder failed", "err", err)
			return
		}
		defer dec.Close()

		rsDown, err := audio.NewSoxrResampler(p.cfg.SampleRate, sttSampleRate)
		if err != nil {
			p.logger.Error("create uplink resampler failed", "err", err)
			return
		}
		defer rsDown.Close()

		pcm48 := make([]int16, audio.FrameSamples20m*2)
		var accum16 []int16

		for payload := range pktCh {
			if ctx.Err() != nil {
				return
			}
			n, err := dec.Decode(payload, pcm48)
			if err != nil || n == 0 {
				continue
			}
			pcm16, err := rsDown.Process(pcm48[:n])
			if err != nil || len(pcm16) == 0 {
				continue
			}
			accum16 = append(accum16, pcm16...)
			for len(accum16) >= sttFrameSamples20ms {
				frame := make([]int16, sttFrameSamples20ms)
				copy(frame, accum16[:sttFrameSamples20ms])
				rem := copy(accum16, accum16[sttFrameSamples20ms:])
				accum16 = accum16[:rem]
				select {
				case frameCh <- frame:
				case <-ctx.Done():
					return
				default:
					p.addDroppedUplink()
				}
			}
		}
	}()

	// Non-blocking RTP reader: drops packets if pktCh is full rather than stalling WebRTC.
	for {
		if ctx.Err() != nil {
			break
		}
		pkt, _, err := remoteTrack.ReadRTP()
		if err != nil {
			break
		}
		if len(pkt.Payload) == 0 {
			continue
		}
		payload := make([]byte, len(pkt.Payload))
		copy(payload, pkt.Payload)
		select {
		case pktCh <- payload:
		default:
			p.addDroppedUplink()
		}
	}
	close(pktCh)
	wg.Wait()
}
