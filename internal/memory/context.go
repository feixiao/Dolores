package memory

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/feixiao/Dolores/internal/provider/llm"
)

const (
	defaultTokenBudget   = 4096
	defaultHighWatermark = 0.80
	defaultLowWatermark  = 0.50
	perMessageOverhead   = 4
)

// SummarizerFunc folds older turns into a rolling conversation summary.
type SummarizerFunc func(ctx context.Context, prevSummary string, turns []Turn) (string, error)

// ShortTermConfig configures short-term context token budgeting and rolling summarization.
type ShortTermConfig struct {
	AccountID     string
	SessionID     string
	SystemPrompt  string
	TokenBudget   int
	HighWatermark float64
	LowWatermark  float64
	Summarizer    SummarizerFunc
}

// ShortTermContext manages in-memory conversation turns, heuristic+calibrated token estimation,
// interrupted-turn formatting, and 80%/50% watermark rolling summarization for a single session.
type ShortTermContext struct {
	cfg ShortTermConfig

	mu             sync.Mutex
	summary        string
	coversUntilSeq int
	turns          []Turn
	nextSeq        int
	resetGen       uint64
	// calibrationScale adjusts raw heuristic token estimates based on observed LLM prompt_tokens.
	calibrationScale float64
	summarizing      bool
}

// NewShortTermContext creates a ShortTermContext with sensible defaults.
func NewShortTermContext(cfg ShortTermConfig) *ShortTermContext {
	if cfg.TokenBudget <= 0 {
		cfg.TokenBudget = defaultTokenBudget
	}
	if cfg.HighWatermark <= 0 || cfg.HighWatermark > 1.0 {
		cfg.HighWatermark = defaultHighWatermark
	}
	if cfg.LowWatermark <= 0 || cfg.LowWatermark >= cfg.HighWatermark {
		cfg.LowWatermark = defaultLowWatermark
	}
	return &ShortTermContext{
		cfg:              cfg,
		calibrationScale: 1.0,
	}
}

// Load restores prior turns and rolling summary (e.g. on session resume).
func (c *ShortTermContext) Load(turns []Turn, summary *SessionSummary) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.turns = nil
	c.summary = ""
	c.coversUntilSeq = 0
	maxSeq := 0

	if summary != nil {
		c.summary = summary.Summary
		c.coversUntilSeq = summary.CoversUntilSeq
		if summary.CoversUntilSeq > maxSeq {
			maxSeq = summary.CoversUntilSeq
		}
	}
	for _, t := range turns {
		if t.TurnSeq > maxSeq {
			maxSeq = t.TurnSeq
		}
		if t.TurnSeq > c.coversUntilSeq {
			c.turns = append(c.turns, t)
		}
	}
	if maxSeq > c.nextSeq {
		c.nextSeq = maxSeq
	}
}

// Reset clears active turns and summary while advancing resetGen so any in-flight
// background summarization cannot write stale state back. nextSeq stays monotonic
// to preserve (session_id, turn_seq, role) uniqueness in persistent stores.
func (c *ShortTermContext) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.turns = nil
	c.summary = ""
	c.coversUntilSeq = 0
	c.resetGen++
}

// NextTurnSeq allocates the next strictly increasing turn sequence number.
func (c *ShortTermContext) NextTurnSeq() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextSeq++
	return c.nextSeq
}

// RecordUserTurn appends a user turn and returns it for optional persistence.
func (c *ShortTermContext) RecordUserTurn(turnSeq int, text string) Turn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if turnSeq > c.nextSeq {
		c.nextSeq = turnSeq
	}
	t := Turn{
		SessionID: c.cfg.SessionID,
		AccountID: c.cfg.AccountID,
		TurnSeq:   turnSeq,
		Role:      "user",
		Text:      strings.TrimSpace(text),
		Status:    TurnStatusComplete,
		CreatedAt: time.Now().UTC(),
	}
	c.turns = append(c.turns, t)
	return t
}

// RecordAssistantTurn appends an assistant turn (marking interrupted when barge-in/cancel occurred)
// and returns it for optional persistence.
func (c *ShortTermContext) RecordAssistantTurn(turnSeq int, text string, interrupted bool) Turn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if turnSeq > c.nextSeq {
		c.nextSeq = turnSeq
	}
	status := TurnStatusComplete
	if interrupted {
		status = TurnStatusInterrupted
	}
	t := Turn{
		SessionID: c.cfg.SessionID,
		AccountID: c.cfg.AccountID,
		TurnSeq:   turnSeq,
		Role:      "assistant",
		Text:      strings.TrimSpace(text),
		Status:    status,
		CreatedAt: time.Now().UTC(),
	}
	c.turns = append(c.turns, t)
	return t
}

// BuildMessages constructs the ordered LLM chat messages from system prompt, rolling summary,
// unsummarized turns (annotating interrupted assistant turns), and optional pending user text.
func (c *ShortTermContext) BuildMessages(pendingUserText string) []llm.ChatMessage {
	c.mu.Lock()
	defer c.mu.Unlock()

	msgs := make([]llm.ChatMessage, 0, len(c.turns)+3)
	if sp := strings.TrimSpace(c.cfg.SystemPrompt); sp != "" {
		msgs = append(msgs, llm.ChatMessage{Role: "system", Content: sp})
	}
	if sum := strings.TrimSpace(c.summary); sum != "" {
		msgs = append(msgs, llm.ChatMessage{
			Role:    "system",
			Content: "Conversation summary so far:\n" + sum,
		})
	}
	for _, t := range c.turns {
		if t.TurnSeq <= c.coversUntilSeq {
			continue
		}
		content := t.Text
		if t.Role == "assistant" && t.Status == TurnStatusInterrupted {
			content = content + " [interrupted by user]"
		}
		msgs = append(msgs, llm.ChatMessage{
			Role:    t.Role,
			Content: content,
		})
	}
	if pending := strings.TrimSpace(pendingUserText); pending != "" {
		msgs = append(msgs, llm.ChatMessage{
			Role:    "user",
			Content: pending,
		})
	}
	return msgs
}

// EstimateTextTokens estimates token count for mixed CJK/ASCII text using a fast character heuristic.
func EstimateTextTokens(text string) int {
	if text == "" {
		return 0
	}
	var cjk, other float64
	for _, r := range text {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			cjk++
		} else {
			other++
		}
	}
	// ~1.5 CJK chars/token, ~4 ASCII chars/token
	est := cjk/1.5 + other/4.0
	if est < 1 {
		return 1
	}
	return int(math.Ceil(est))
}

func (c *ShortTermContext) estimateMessagesLocked(msgs []llm.ChatMessage) int {
	total := 0
	for _, m := range msgs {
		total += perMessageOverhead + EstimateTextTokens(m.Content)
	}
	return int(math.Ceil(float64(total) * c.calibrationScale))
}

// EstimatedTokens returns the calibrated token estimate of the current short-term context.
func (c *ShortTermContext) EstimatedTokens() int {
	msgs := c.BuildMessages("")
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.estimateMessagesLocked(msgs)
}

// CalibrateUsage updates the heuristic calibration scale using actual prompt_tokens reported by the LLM.
func (c *ShortTermContext) CalibrateUsage(promptTokens int, msgs []llm.ChatMessage) {
	if promptTokens <= 0 || len(msgs) == 0 {
		return
	}
	raw := 0
	for _, m := range msgs {
		raw += perMessageOverhead + EstimateTextTokens(m.Content)
	}
	if raw <= 0 {
		return
	}
	observed := float64(promptTokens) / float64(raw)
	// Clamp ratio to avoid extreme outliers from provider quirks.
	if observed < 0.25 {
		observed = 0.25
	} else if observed > 4.0 {
		observed = 4.0
	}
	c.mu.Lock()
	// Exponential moving average (alpha = 0.3)
	c.calibrationScale = 0.7*c.calibrationScale + 0.3*observed
	c.mu.Unlock()
}

// NeedsSummary reports whether estimated context tokens reached or exceeded the high watermark.
func (c *ShortTermContext) NeedsSummary() bool {
	if c.cfg.Summarizer == nil {
		return false
	}
	high := int(math.Floor(float64(c.cfg.TokenBudget) * c.cfg.HighWatermark))
	if high <= 0 {
		return false
	}
	return c.EstimatedTokens() >= high
}

// Compact folds oldest unsummarized turns into a rolling summary until estimated tokens drop
// below LowWatermark (retaining at least the 2 most recent turns when possible).
// Safe to invoke from a background goroutine; ignores stale results if Reset() occurred mid-flight.
func (c *ShortTermContext) Compact(ctx context.Context) (*SessionSummary, error) {
	if c.cfg.Summarizer == nil {
		return nil, nil
	}

	c.mu.Lock()
	if c.summarizing {
		c.mu.Unlock()
		return nil, nil
	}
	high := int(math.Floor(float64(c.cfg.TokenBudget) * c.cfg.HighWatermark))
	low := int(math.Floor(float64(c.cfg.TokenBudget) * c.cfg.LowWatermark))

	// Collect unsummarized turns
	var active []Turn
	for _, t := range c.turns {
		if t.TurnSeq > c.coversUntilSeq {
			active = append(active, t)
		}
	}
	if len(active) <= 2 {
		c.mu.Unlock()
		return nil, nil
	}

	// Estimate current token total
	curTokens := 0
	if sp := strings.TrimSpace(c.cfg.SystemPrompt); sp != "" {
		curTokens += perMessageOverhead + EstimateTextTokens(sp)
	}
	if sum := strings.TrimSpace(c.summary); sum != "" {
		curTokens += perMessageOverhead + EstimateTextTokens("Conversation summary so far:\n"+sum)
	}
	turnCosts := make([]int, len(active))
	for i, t := range active {
		turnCosts[i] = perMessageOverhead + EstimateTextTokens(t.Text)
		curTokens += turnCosts[i]
	}
	curTokens = int(math.Ceil(float64(curTokens) * c.calibrationScale))
	if curTokens < high {
		c.mu.Unlock()
		return nil, nil
	}

	// Select oldest turns to fold until remaining <= low (keeping at least 2 recent turns)
	foldCount := 0
	remTokens := curTokens
	for foldCount < len(active)-2 && remTokens > low {
		remTokens -= int(math.Ceil(float64(turnCosts[foldCount]) * c.calibrationScale))
		foldCount++
	}
	if foldCount == 0 {
		foldCount = 1
	}

	toFold := make([]Turn, foldCount)
	copy(toFold, active[:foldCount])
	prevSummary := c.summary
	gen := c.resetGen
	untilSeq := toFold[len(toFold)-1].TurnSeq
	c.summarizing = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.summarizing = false
		c.mu.Unlock()
	}()

	newSummary, err := c.cfg.Summarizer(ctx, prevSummary, toFold)
	if err != nil {
		return nil, err
	}
	newSummary = strings.TrimSpace(newSummary)
	if newSummary == "" {
		return nil, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// Discard stale summary if session was reset while summarizing
	if c.resetGen != gen {
		return nil, nil
	}
	c.summary = newSummary
	if untilSeq > c.coversUntilSeq {
		c.coversUntilSeq = untilSeq
	}
	// Prune folded turns from active slice
	var kept []Turn
	for _, t := range c.turns {
		if t.TurnSeq > c.coversUntilSeq {
			kept = append(kept, t)
		}
	}
	c.turns = kept

	return &SessionSummary{
		SessionID:      c.cfg.SessionID,
		AccountID:      c.cfg.AccountID,
		Summary:        c.summary,
		CoversUntilSeq: c.coversUntilSeq,
		UpdatedAt:      time.Now().UTC(),
	}, nil
}

// Snapshot returns a copy of current summary, coversUntilSeq, and unsummarized turns.
func (c *ShortTermContext) Snapshot() (summary string, coversUntil int, turns []Turn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Turn, len(c.turns))
	copy(out, c.turns)
	return c.summary, c.coversUntilSeq, out
}

// NewLLMSummarizer wraps an llm.Client (main or dedicated summary_llm) as a SummarizerFunc.
func NewLLMSummarizer(client llm.Client, model string) SummarizerFunc {
	if client == nil {
		return nil
	}
	return func(ctx context.Context, prevSummary string, turns []Turn) (string, error) {
		var b strings.Builder
		if strings.TrimSpace(prevSummary) != "" {
			b.WriteString("Previous summary:\n")
			b.WriteString(prevSummary)
			b.WriteString("\n\n")
		}
		b.WriteString("New conversation turns to fold into the summary:\n")
		for _, t := range turns {
			label := t.Role
			if t.Status == TurnStatusInterrupted {
				label += " (interrupted)"
			}
			fmt.Fprintf(&b, "%s: %s\n", label, t.Text)
		}
		resp, err := client.Chat(ctx, &llm.ChatRequest{
			Model: model,
			Messages: []llm.ChatMessage{
				{
					Role:    "system",
					Content: "Summarize the conversation concisely, preserving key facts, user preferences, and open context. Reply with the updated summary only.",
				},
				{
					Role:    "user",
					Content: b.String(),
				},
			},
			MaxTokens: 512,
		}, nil)
		if err != nil {
			return "", err
		}
		if resp == nil {
			return "", nil
		}
		return strings.TrimSpace(resp.Content), nil
	}
}
