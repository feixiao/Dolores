package memory

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/feixiao/Dolores/internal/provider/llm"
)

type flakyStore struct {
	*MemStore
	fail atomic.Bool
}

func (f *flakyStore) AppendTurn(ctx context.Context, t Turn) error {
	if f.fail.Load() {
		return errors.New("pg connection refused")
	}
	return f.MemStore.AppendTurn(ctx, t)
}

func TestResilientStoreQueueFlushAndBoundedDrop(t *testing.T) {
	inner := &flakyStore{MemStore: NewMemStore()}
	_, _ = inner.CreateSession(context.Background(), Session{ID: "sess-r", AccountID: "acct-1"})
	inner.fail.Store(true)

	rs := NewResilientStore(inner, ResilientConfig{
		MaxQueue:      2,
		RetryInterval: 50 * time.Millisecond,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	defer rs.Close()

	// 3 failed writes into queue of cap 2 -> 1 oldest dropped, Unpersisted=true
	for seq := 1; seq <= 3; seq++ {
		_ = rs.AppendTurn(context.Background(), Turn{
			SessionID: "sess-r",
			AccountID: "acct-1",
			TurnSeq:   seq,
			Role:      "user",
			Text:      "msg",
			Status:    TurnStatusComplete,
		})
	}
	if !rs.Unpersisted() || rs.PendingCount() != 2 || rs.DroppedWrites() != 1 {
		t.Fatalf("unexpected state: unpersisted=%v pending=%d dropped=%d",
			rs.Unpersisted(), rs.PendingCount(), rs.DroppedWrites())
	}

	// Recover DB and flush
	inner.fail.Store(false)
	if err := rs.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if rs.Unpersisted() || rs.PendingCount() != 0 {
		t.Fatalf("expected flushed state, unpersisted=%v pending=%d", rs.Unpersisted(), rs.PendingCount())
	}
	turns, err := inner.ListTurns(context.Background(), "acct-1", "sess-r")
	if err != nil || len(turns) != 2 || turns[0].TurnSeq != 2 || turns[1].TurnSeq != 3 {
		t.Fatalf("unexpected persisted turns: %+v err=%v", turns, err)
	}
}

type mockLLM struct {
	fn func(ctx context.Context, req *llm.ChatRequest) (*llm.ChatResponse, error)
}

func (m *mockLLM) Chat(ctx context.Context, req *llm.ChatRequest, _ llm.StreamFunc) (*llm.ChatResponse, error) {
	return m.fn(ctx, req)
}

type mockEmbed struct {
	fn func(ctx context.Context, inputs []string) ([][]float32, error)
}

func (m *mockEmbed) Embed(ctx context.Context, inputs []string) ([][]float32, error) {
	return m.fn(ctx, inputs)
}

func TestLongTermExtractReplaceWatermarkAndFallback(t *testing.T) {
	store := NewMemStore()
	_, _ = store.EnsureAccount(context.Background(), "acct-1")

	reply := `[{"category":"preference","content":"User prefers black coffee","confidence":0.95}]`
	llmClient := &mockLLM{fn: func(_ context.Context, _ *llm.ChatRequest) (*llm.ChatResponse, error) {
		return &llm.ChatResponse{Content: reply}, nil
	}}
	embClient := &mockEmbed{fn: func(_ context.Context, inputs []string) ([][]float32, error) {
		out := make([][]float32, len(inputs))
		for i := range inputs {
			out[i] = []float32{1, 0, 0}
		}
		return out, nil
	}}

	mgr := NewLongTermManager(LongTermConfig{
		Store:         store,
		LLM:           llmClient,
		Embedding:     embClient,
		TopK:          5,
		MinSimilarity: 0.70,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	// 1. Extract initial fact
	n, err := mgr.ExtractAndStore(context.Background(), "acct-1", "sess-1", []Turn{
		{TurnSeq: 1, Role: "user", Text: "I love black coffee"},
	})
	if err != nil || n != 1 {
		t.Fatalf("ExtractAndStore 1: n=%d err=%v", n, err)
	}

	// 2. Extract contradicting/updated fact with same embedding -> replaces in place (still 1 fact)
	reply = `[{"category":"preference","content":"User now prefers green tea","confidence":0.98}]`
	n, err = mgr.ExtractAndStore(context.Background(), "acct-1", "sess-2", []Turn{
		{TurnSeq: 2, Role: "user", Text: "Actually I switched to green tea"},
	})
	if err != nil || n != 1 {
		t.Fatalf("ExtractAndStore 2: n=%d err=%v", n, err)
	}

	facts := mgr.Retrieve(context.Background(), "acct-1", "what drink do I like?")
	if len(facts) != 1 || facts[0].Content != "User now prefers green tea" {
		t.Fatalf("expected replaced fact in cross-session retrieval, got %+v", facts)
	}
	if prompt := FormatFactsForPrompt(facts); !strings.Contains(prompt, "green tea") {
		t.Fatalf("FormatFactsForPrompt = %q", prompt)
	}

	// 3. Watermark test: DELETE /memory sets memory_cleared_at during an in-flight extraction -> write-back blocked
	started := make(chan struct{})
	release := make(chan struct{})
	slowLLM := &mockLLM{fn: func(_ context.Context, _ *llm.ChatRequest) (*llm.ChatResponse, error) {
		close(started)
		<-release
		return &llm.ChatResponse{Content: `[{"category":"profile","content":"Should not be written back","confidence":0.9}]`}, nil
	}}
	slowMgr := NewLongTermManager(LongTermConfig{
		Store:     store,
		LLM:       slowLLM,
		Embedding: embClient,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	done := make(chan int, 1)
	go func() {
		cnt, _ := slowMgr.ExtractAndStore(context.Background(), "acct-1", "sess-3", []Turn{
			{TurnSeq: 1, Role: "user", Text: "Remember this"},
		})
		done <- cnt
	}()
	<-started
	time.Sleep(5 * time.Millisecond)
	if err := store.ClearAccountMemory(context.Background(), "acct-1", time.Now().UTC()); err != nil {
		t.Fatalf("ClearAccountMemory: %v", err)
	}
	close(release)

	if written := <-done; written != 0 {
		t.Fatalf("expected 0 facts written after memory_cleared_at watermark, got %d", written)
	}
	remaining, _ := store.ListFacts(context.Background(), "acct-1", 10)
	if len(remaining) != 0 {
		t.Fatalf("expected 0 facts after ClearAccountMemory, got %+v", remaining)
	}

	// 4. Retrieval fallback: embedding failure degrades gracefully to nil (short-term only)
	failEmbMgr := NewLongTermManager(LongTermConfig{
		Store: store,
		Embedding: &mockEmbed{fn: func(context.Context, []string) ([][]float32, error) {
			return nil, errors.New("embedding server down")
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if got := failEmbMgr.Retrieve(context.Background(), "acct-1", "query"); got != nil {
		t.Fatalf("expected nil on embedding failure, got %+v", got)
	}
}
