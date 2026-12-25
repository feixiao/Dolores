package audio

import (
	"context"
	"errors"
	"sync"
	"time"
)

// FrameWriter receives encoded Opus packets paced at real-time intervals (20ms).
type FrameWriter func(opus []byte, duration time.Duration) error

// SentenceProgress records real-time sending progress for one synthesized sentence,
// allowing interruption logic to know which sentences were actually sent to the client.
type SentenceProgress struct {
	SentenceIndex int
	Text          string
	StartedAt     time.Time
	CompletedAt   time.Time
	FramesSent    int
	Completed     bool
}

// Pacer encodes 48kHz mono PCM into 20ms Opus frames and paces emission at real-time
// cadence so audio does not burst/buffer ahead in SFU or client playback queues.
type Pacer struct {
	enc           *OpusEncoder
	writeFn       FrameWriter
	frameSamples  int
	frameDuration time.Duration

	mu       sync.Mutex
	tailPCM  []int16
	opusBuf  []byte
	nextSend time.Time
	progress map[int]*SentenceProgress
	order    []int
	closed   bool
}

type PacerConfig struct {
	FrameDuration time.Duration // defaults to 20ms
	SampleRate    int           // defaults to 48000
	Channels      int           // defaults to 1
}

func NewPacer(writeFn FrameWriter, cfg PacerConfig) (*Pacer, error) {
	if writeFn == nil {
		return nil, errors.New("pacer writeFn is required")
	}
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = SampleRate48k
	}
	if cfg.Channels <= 0 {
		cfg.Channels = ChannelsMono
	}
	if cfg.FrameDuration <= 0 {
		cfg.FrameDuration = 20 * time.Millisecond
	}
	// Opus frame sample count for 20ms at 48kHz is 960.
	// Allow smaller FrameDuration in tests while keeping 960 samples per encoded Opus packet.
	frameSamples := (cfg.SampleRate * 20 / 1000) * cfg.Channels
	enc, err := NewOpusEncoder(cfg.SampleRate, cfg.Channels)
	if err != nil {
		return nil, err
	}
	return &Pacer{
		enc:           enc,
		writeFn:       writeFn,
		frameSamples:  frameSamples,
		frameDuration: cfg.FrameDuration,
		opusBuf:       make([]byte, 4000),
		progress:      make(map[int]*SentenceProgress),
	}, nil
}

// WriteSentence appends 48kHz mono PCM for sentenceIdx and emits complete 20ms Opus frames
// at real-time cadence. The first frame of a turn is emitted immediately without initial delay.
func (p *Pacer) WriteSentence(ctx context.Context, sentenceIdx int, text string, pcm48k []int16) error {
	if len(pcm48k) == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errors.New("pacer closed")
	}

	sp := p.ensureProgressLocked(sentenceIdx, text)
	p.tailPCM = append(p.tailPCM, pcm48k...)

	for len(p.tailPCM) >= p.frameSamples {
		if err := p.emitOneFrameLocked(ctx, sp, p.tailPCM[:p.frameSamples]); err != nil {
			return err
		}
		// Shift remaining samples to front without unbounded backing-array growth.
		rem := copy(p.tailPCM, p.tailPCM[p.frameSamples:])
		p.tailPCM = p.tailPCM[:rem]
	}
	return nil
}

// FinishSentence pads any remaining partial tail frame with silence, emits it, and marks
// the sentence completed.
func (p *Pacer) FinishSentence(ctx context.Context, sentenceIdx int, text string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errors.New("pacer closed")
	}
	sp := p.ensureProgressLocked(sentenceIdx, text)

	if len(p.tailPCM) > 0 {
		padded := make([]int16, p.frameSamples)
		copy(padded, p.tailPCM)
		p.tailPCM = p.tailPCM[:0]
		if err := p.emitOneFrameLocked(ctx, sp, padded); err != nil {
			return err
		}
	}
	sp.Completed = true
	sp.CompletedAt = time.Now()
	return nil
}

func (p *Pacer) emitOneFrameLocked(ctx context.Context, sp *SentenceProgress, frame []int16) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	if !p.nextSend.IsZero() {
		if wait := p.nextSend.Sub(now); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			now = time.Now()
		}
	}
	n, err := p.enc.Encode(frame, p.opusBuf)
	if err != nil {
		return err
	}
	pkt := make([]byte, n)
	copy(pkt, p.opusBuf[:n])

	if err := p.writeFn(pkt, 20*time.Millisecond); err != nil {
		return err
	}
	if sp.StartedAt.IsZero() {
		sp.StartedAt = now
	}
	sp.FramesSent++

	// Advance pacing deadline; snap to now if we fell behind by more than 2 frames.
	if p.nextSend.IsZero() || now.Sub(p.nextSend) > 2*p.frameDuration {
		p.nextSend = now.Add(p.frameDuration)
	} else {
		p.nextSend = p.nextSend.Add(p.frameDuration)
	}
	return nil
}

func (p *Pacer) ensureProgressLocked(sentenceIdx int, text string) *SentenceProgress {
	sp, ok := p.progress[sentenceIdx]
	if !ok {
		sp = &SentenceProgress{
			SentenceIndex: sentenceIdx,
			Text:          text,
		}
		p.progress[sentenceIdx] = sp
		p.order = append(p.order, sentenceIdx)
	} else if sp.Text == "" && text != "" {
		sp.Text = text
	}
	return sp
}

// Flush drops buffered partial PCM and resets pacing clock for immediate cancellation/barge-in.
func (p *Pacer) Flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tailPCM = p.tailPCM[:0]
	p.nextSend = time.Time{}
}

// ResetTurn clears both buffered PCM and recorded sentence progress for a new turn.
func (p *Pacer) ResetTurn() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tailPCM = p.tailPCM[:0]
	p.nextSend = time.Time{}
	clear(p.progress)
	p.order = p.order[:0]
}

// Progress returns an ordered snapshot of all sentences touched during the current turn.
func (p *Pacer) Progress() []SentenceProgress {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]SentenceProgress, 0, len(p.order))
	for _, idx := range p.order {
		if sp, ok := p.progress[idx]; ok {
			out = append(out, *sp)
		}
	}
	return out
}

func (p *Pacer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		p.enc.Close()
	}
}
