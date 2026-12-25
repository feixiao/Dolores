package memory

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/feixiao/Dolores/internal/observability"
	"github.com/feixiao/Dolores/internal/provider/embedding"
	"github.com/feixiao/Dolores/internal/provider/llm"
)

// LongTermConfig configures long-term fact extraction and retrieval.
type LongTermConfig struct {
	Store         Store
	LLM           llm.Client
	LLMModel      string
	Embedding     embedding.Client // optional; when nil, retrieval degrades to confidence/recency
	TopK          int              // default 5
	MinSimilarity float64          // default 0.70
	Logger        *slog.Logger
	Metrics       *observability.Metrics
}

// LongTermManager extracts durable user facts from conversations, updates/replaces similar
// facts while respecting memory_cleared_at, and retrieves relevant facts with graceful fallback.
type LongTermManager struct {
	cfg LongTermConfig
}

// NewLongTermManager creates a LongTermManager.
func NewLongTermManager(cfg LongTermConfig) *LongTermManager {
	if cfg.TopK <= 0 {
		cfg.TopK = 5
	}
	if cfg.MinSimilarity <= 0 {
		cfg.MinSimilarity = 0.70
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &LongTermManager{cfg: cfg}
}

// Retrieve returns relevant long-term facts for accountID.
// - If Embedding is configured, embeds queryText and runs Top-K vector search (>= MinSimilarity).
// - If Embedding is nil, degrades to confidence/recency ordering.
// - If embedding or store lookup fails, logs a warning and returns nil (short-term context only).
func (m *LongTermManager) Retrieve(ctx context.Context, accountID, queryText string) []MemoryFact {
	if m == nil || m.cfg.Store == nil || accountID == "" {
		return nil
	}
	var queryVec []float32
	if m.cfg.Embedding != nil && strings.TrimSpace(queryText) != "" {
		vecs, err := m.cfg.Embedding.Embed(ctx, []string{queryText})
		if err != nil {
			m.cfg.Metrics.RecordMemoryOp("retrieve", err)
			m.cfg.Logger.Warn("long-term memory embedding failed, degrading to short-term only",
				"account_id", accountID, "err", err)
			return nil
		}
		if len(vecs) > 0 {
			queryVec = vecs[0]
		}
	}
	facts, err := m.cfg.Store.SearchFacts(ctx, accountID, queryVec, m.cfg.TopK, m.cfg.MinSimilarity)
	m.cfg.Metrics.RecordMemoryOp("retrieve", err)
	if err != nil {
		m.cfg.Logger.Warn("long-term memory retrieval failed, degrading to short-term only",
			"account_id", accountID, "err", err)
		return nil
	}
	return facts
}

type extractedFact struct {
	Category   string  `json:"category"`
	Content    string  `json:"content"`
	Confidence float64 `json:"confidence"`
}

// ExtractAndStore asks the configured LLM to extract durable user facts from turns,
// embeds them (when Embedding is configured), deduplicates/replaces highly similar facts,
// and upserts them subject to the account's memory_cleared_at watermark.
func (m *LongTermManager) ExtractAndStore(ctx context.Context, accountID, sessionID string, turns []Turn) (int, error) {
	if m == nil || m.cfg.Store == nil || m.cfg.LLM == nil || accountID == "" || len(turns) == 0 {
		return 0, nil
	}

	// Capture watermark timestamp BEFORE LLM extraction so a concurrent DELETE /memory
	// sets memory_cleared_at > extractedAt and prevents stale write-back.
	extractedAt := time.Now().UTC()

	var conv strings.Builder
	maxTurnSeq := 0
	for _, t := range turns {
		if t.TurnSeq > maxTurnSeq {
			maxTurnSeq = t.TurnSeq
		}
		fmt.Fprintf(&conv, "%s: %s\n", t.Role, t.Text)
	}

	resp, err := m.cfg.LLM.Chat(ctx, &llm.ChatRequest{
		Model: m.cfg.LLMModel,
		Messages: []llm.ChatMessage{
			{
				Role: "system",
				Content: `Extract durable user preferences, profile facts, or recurring constraints from the conversation.
Return ONLY a JSON array of objects with fields: "category" (e.g. "preference", "profile", "constraint"), "content" (concise statement), and "confidence" (0.0 to 1.0).
If there are no durable facts, return [].`,
			},
			{
				Role:    "user",
				Content: conv.String(),
			},
		},
		MaxTokens: 512,
	}, nil)
	if err != nil {
		return 0, err
	}
	if resp == nil || strings.TrimSpace(resp.Content) == "" {
		return 0, nil
	}

	raw := extractJSONArray(resp.Content)
	var items []extractedFact
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return 0, fmt.Errorf("parse extracted facts JSON: %w", err)
	}
	if len(items) == 0 {
		return 0, nil
	}

	// Batch embed extracted fact contents when embedding provider is configured
	var vecs [][]float32
	if m.cfg.Embedding != nil {
		texts := make([]string, len(items))
		for i, it := range items {
			texts[i] = it.Content
		}
		if embedded, err := m.cfg.Embedding.Embed(ctx, texts); err == nil && len(embedded) == len(items) {
			vecs = embedded
		}
	}

	stored := 0
	for i, it := range items {
		content := strings.TrimSpace(it.Content)
		if content == "" {
			continue
		}
		cat := strings.TrimSpace(it.Category)
		if cat == "" {
			cat = "general"
		}
		conf := it.Confidence
		if conf <= 0 || conf > 1.0 {
			conf = 0.85
		}

		factID := newFactID()
		var vec []float32
		if i < len(vecs) {
			vec = vecs[i]
		}

		// Similarity match: if an existing fact is highly similar (>= 0.85), update/replace it in place.
		if len(vec) > 0 {
			if existing, err := m.cfg.Store.SearchFacts(ctx, accountID, vec, 1, 0.85); err == nil && len(existing) > 0 {
				factID = existing[0].ID
			}
		}

		written, err := m.cfg.Store.UpsertFact(ctx, MemoryFact{
			ID:              factID,
			AccountID:       accountID,
			Category:        cat,
			Content:         content,
			Embedding:       vec,
			Confidence:      conf,
			SourceSessionID: sessionID,
			SourceTurnSeq:   maxTurnSeq,
		}, extractedAt)
		if err != nil {
			m.cfg.Logger.Warn("upsert extracted fact failed", "account_id", accountID, "err", err)
			continue
		}
		if written {
			stored++
		}
	}
	return stored, nil
}

// FormatFactsForPrompt formats retrieved long-term facts into a concise system prompt block.
func FormatFactsForPrompt(facts []MemoryFact) string {
	if len(facts) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("Known user facts:\n")
	for _, f := range facts {
		fmt.Fprintf(&b, "- [%s] %s\n", f.Category, f.Content)
	}
	return strings.TrimSpace(b.String())
}

func extractJSONArray(s string) string {
	start := strings.IndexByte(s, '[')
	end := strings.LastIndexByte(s, ']')
	if start >= 0 && end > start {
		return s[start : end+1]
	}
	return strings.TrimSpace(s)
}

func newFactID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "fact_" + hex.EncodeToString(b[:])
}
