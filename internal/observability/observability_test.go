package observability

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsSnapshotAndPrometheus(t *testing.T) {
	m := NewMetrics()
	m.SetActiveSessionsProvider(func() int { return 3 })
	m.SetUnpersistedProvider(func() int64 { return 2 })

	m.ObserveTurnLatencies(120*time.Millisecond, 30*time.Millisecond, 45*time.Millisecond, 40*time.Millisecond, 250*time.Millisecond)
	m.ObserveTurnLatencies(200*time.Millisecond, 50*time.Millisecond, 75*time.Millisecond, 60*time.Millisecond, 400*time.Millisecond)
	m.RecordBargeIn(12 * time.Millisecond)
	m.RecordBargeIn(18 * time.Millisecond)
	m.RecordFalseBargeIn()

	m.AddDroppedUplinkFrames(4)
	m.AddDroppedLateChunks(7)
	m.RecordProviderCall("llm", 1, nil)
	m.RecordProviderCall("llm", 2, errors.New("upstream 503"))
	m.RecordMemoryOp("append_turn", nil)
	m.RecordMemoryOp("append_turn", errors.New("pg down"))
	m.AddSessionTask("sess-1", 2)

	snap := m.Snapshot()
	if snap.FirstAudioLatencyMs.Count != 2 || snap.FirstAudioLatencyMs.P50Ms != 120 || snap.FirstAudioLatencyMs.P95Ms != 200 {
		t.Fatalf("unexpected first audio summary: %+v", snap.FirstAudioLatencyMs)
	}
	if snap.BargeInTotal != 2 || snap.FalseBargeInTotal != 1 || snap.FalseBargeInRate != 0.5 {
		t.Fatalf("unexpected barge-in metrics: %+v", snap)
	}
	if snap.DroppedUplinkFrames != 4 || snap.DroppedLateChunks != 7 {
		t.Fatalf("unexpected drops: uplink=%d late=%d", snap.DroppedUplinkFrames, snap.DroppedLateChunks)
	}
	if snap.Providers["llm"].Requests != 2 || snap.Providers["llm"].Errors != 1 || snap.Providers["llm"].Retries != 3 || snap.Providers["llm"].ErrorRate != 0.5 {
		t.Fatalf("unexpected provider stats: %+v", snap.Providers["llm"])
	}
	if snap.Memory["append_turn"].Ops != 2 || snap.Memory["append_turn"].Errors != 1 || snap.Memory["append_turn"].ErrorRate != 0.5 {
		t.Fatalf("unexpected memory stats: %+v", snap.Memory["append_turn"])
	}
	if snap.MemoryUnpersistedWrites != 2 || snap.ActiveSessions != 3 || snap.SessionActiveTasks["sess-1"] != 2 {
		t.Fatalf("unexpected gauges/tasks: unpersisted=%d active=%d tasks=%+v",
			snap.MemoryUnpersistedWrites, snap.ActiveSessions, snap.SessionActiveTasks)
	}

	// Prometheus exposition
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rw := httptest.NewRecorder()
	m.ServeHTTP(rw, req)
	body := rw.Body.String()
	for _, want := range []string{
		"dolores_first_audio_latency_ms_count 2",
		"dolores_false_barge_in_rate 0.5000",
		`dolores_provider_retries_total{provider="llm"} 3`,
		`dolores_memory_errors_total{op="append_turn"} 1`,
		`dolores_session_active_tasks{session_id="sess-1"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("prometheus output missing %q:\n%s", want, body)
		}
	}

	// JSON output
	reqJSON := httptest.NewRequest(http.MethodGet, "/metrics?format=json", nil)
	rwJSON := httptest.NewRecorder()
	m.ServeHTTP(rwJSON, reqJSON)
	var decoded MetricsSnapshot
	if err := json.Unmarshal(rwJSON.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode JSON /metrics: %v", err)
	}
	if decoded.ActiveSessions != 3 {
		t.Fatalf("decoded active_sessions=%d, want 3", decoded.ActiveSessions)
	}
}

func TestRedactingHandlerScrubsSecretsAndTranscripts(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(NewRedactingHandler(
		slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}),
	)).With("api_key", "super-secret-key")

	logger.WithGroup("turn").Info("user spoke Bearer tok-abc123",
		"transcript", "my bank pin is 1234",
		"assistant_text", "hello there",
		"dsn", "postgres://dolores:secretpw@db:5432/dolores",
		"err", errors.New("failed calling https://x?token=mysecret"),
		"session_id", "sess-safe",
	)

	out := buf.String()
	for _, leaked := range []string{"super-secret-key", "tok-abc123", "my bank pin is 1234", "hello there", "secretpw", "mysecret"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("redacting logger leaked %q in %s", leaked, out)
		}
	}
	for _, want := range []string{"[REDACTED]", "[REDACTED_TEXT]", "sess-safe"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in redacted log: %s", want, out)
		}
	}
}
