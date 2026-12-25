package memory

import (
	"context"
	"strings"
	"testing"
)

func TestShortTermContextTokenEstimationAndCalibration(t *testing.T) {
	ctxMgr := NewShortTermContext(ShortTermConfig{
		AccountID:    "acct-1",
		SessionID:    "sess-1",
		SystemPrompt: "You are Dolores.",
		TokenBudget:  1000,
	})
	seq := ctxMgr.NextTurnSeq()
	ctxMgr.RecordUserTurn(seq, "Hello world, this is a test message.")
	ctxMgr.RecordAssistantTurn(seq, "你好，这是一个测试回复。", false)

	msgs := ctxMgr.BuildMessages("")
	before := ctxMgr.EstimatedTokens()
	if before <= 0 {
		t.Fatalf("expected positive token estimate, got %d", before)
	}

	// Calibrate with actual prompt_tokens = 2x heuristic -> estimate should move upward
	ctxMgr.CalibrateUsage(before*2, msgs)
	after := ctxMgr.EstimatedTokens()
	if after <= before {
		t.Fatalf("expected calibrated estimate > %d, got %d", before, after)
	}
}

func TestShortTermContextRollingSummaryWatermarksAndResetSafety(t *testing.T) {
	var summaryCalls int
	ctxMgr := NewShortTermContext(ShortTermConfig{
		AccountID:     "acct-1",
		SessionID:     "sess-sum",
		TokenBudget:   120,
		HighWatermark: 0.80, // 96 tokens
		LowWatermark:  0.50, // 60 tokens
		Summarizer: func(_ context.Context, prev string, turns []Turn) (string, error) {
			summaryCalls++
			return "User asked about weather and food.", nil
		},
	})

	// Add 4 turns (~30 tokens each -> > 96 tokens)
	for i := 1; i <= 4; i++ {
		seq := ctxMgr.NextTurnSeq()
		ctxMgr.RecordUserTurn(seq, strings.Repeat("今天北京天气怎么样？", 3))
		ctxMgr.RecordAssistantTurn(seq, strings.Repeat("今天天气晴朗适合出门。", 3), false)
	}

	if !ctxMgr.NeedsSummary() {
		t.Fatalf("expected NeedsSummary=true at %d tokens (budget 120)", ctxMgr.EstimatedTokens())
	}

	sum, err := ctxMgr.Compact(context.Background())
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if sum == nil || summaryCalls != 1 {
		t.Fatalf("expected 1 summary, got sum=%v calls=%d", sum, summaryCalls)
	}
	if sum.CoversUntilSeq <= 0 {
		t.Fatalf("expected positive CoversUntilSeq, got %d", sum.CoversUntilSeq)
	}
	if est := ctxMgr.EstimatedTokens(); est >= 96 {
		t.Fatalf("expected tokens to drop below high watermark after compaction, got %d", est)
	}

	// Verify BuildMessages includes summary and only unsummarized turns
	msgs := ctxMgr.BuildMessages("")
	if len(msgs) < 2 || !strings.Contains(msgs[0].Content, "User asked about weather and food.") {
		t.Fatalf("expected summary system message first, got %+v", msgs)
	}

	// Verify Reset() discards in-flight stale summary
	started := make(chan struct{})
	release := make(chan struct{})
	ctxMgr2 := NewShortTermContext(ShortTermConfig{
		AccountID:     "acct-1",
		SessionID:     "sess-reset",
		TokenBudget:   80,
		HighWatermark: 0.80,
		LowWatermark:  0.50,
		Summarizer: func(_ context.Context, prev string, turns []Turn) (string, error) {
			close(started)
			<-release
			return "stale summary", nil
		},
	})
	for range 3 {
		seq := ctxMgr2.NextTurnSeq()
		ctxMgr2.RecordUserTurn(seq, strings.Repeat("这是一段较长的对话内容。", 3))
		ctxMgr2.RecordAssistantTurn(seq, strings.Repeat("这是较长的助手回复内容。", 3), false)
	}

	done := make(chan *SessionSummary, 1)
	go func() {
		s, _ := ctxMgr2.Compact(context.Background())
		done <- s
	}()
	<-started
	ctxMgr2.Reset()
	close(release)

	if s := <-done; s != nil {
		t.Fatalf("expected stale summary to be discarded after Reset(), got %+v", s)
	}
	gotSum, _, gotTurns := ctxMgr2.Snapshot()
	if gotSum != "" || len(gotTurns) != 0 {
		t.Fatalf("expected empty state after Reset(), got sum=%q turns=%d", gotSum, len(gotTurns))
	}
}

func TestShortTermContextInterruptedAnnotationAndLoad(t *testing.T) {
	ctxMgr := NewShortTermContext(ShortTermConfig{
		AccountID: "acct-1",
		SessionID: "sess-int",
	})
	seq := ctxMgr.NextTurnSeq()
	ctxMgr.RecordUserTurn(seq, "讲一个长故事")
	ctxMgr.RecordAssistantTurn(seq, "从前有座山，山里有座庙。", true)

	msgs := ctxMgr.BuildMessages("")
	if len(msgs) != 2 {
		t.Fatalf("len(msgs)=%d, want 2", len(msgs))
	}
	if !strings.HasSuffix(msgs[1].Content, "[interrupted by user]") {
		t.Fatalf("expected interrupted annotation, got %q", msgs[1].Content)
	}

	// Verify Load restores turns after CoversUntilSeq and advances nextSeq
	restored := NewShortTermContext(ShortTermConfig{
		AccountID: "acct-1",
		SessionID: "sess-int",
	})
	_, _, turns := ctxMgr.Snapshot()
	restored.Load(turns, &SessionSummary{
		SessionID:      "sess-int",
		AccountID:      "acct-1",
		Summary:        "Earlier context",
		CoversUntilSeq: 0,
	})
	if next := restored.NextTurnSeq(); next != 2 {
		t.Fatalf("restored NextTurnSeq=%d, want 2", next)
	}
}
