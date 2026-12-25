// Package observability provides Prometheus/JSON runtime metrics and redacting structured logging.
package observability

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const latencyWindowSize = 1024

type latencyTracker struct {
	mu      sync.Mutex
	count   int64
	sumMs   float64
	maxMs   float64
	samples [latencyWindowSize]float64
	head    int
	filled  int
}

func (l *latencyTracker) Observe(d time.Duration) {
	if d < 0 {
		return
	}
	ms := float64(d) / float64(time.Millisecond)
	l.mu.Lock()
	l.count++
	l.sumMs += ms
	if ms > l.maxMs {
		l.maxMs = ms
	}
	l.samples[l.head] = ms
	l.head = (l.head + 1) % latencyWindowSize
	if l.filled < latencyWindowSize {
		l.filled++
	}
	l.mu.Unlock()
}

// LatencySummary summarizes observed durations in milliseconds.
type LatencySummary struct {
	Count int64   `json:"count"`
	SumMs float64 `json:"sum_ms"`
	AvgMs float64 `json:"avg_ms"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	MaxMs float64 `json:"max_ms"`
}

func (l *latencyTracker) Snapshot() LatencySummary {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.count == 0 {
		return LatencySummary{}
	}
	buf := make([]float64, l.filled)
	copy(buf, l.samples[:l.filled])
	sort.Float64s(buf)
	return LatencySummary{
		Count: l.count,
		SumMs: round2(l.sumMs),
		AvgMs: round2(l.sumMs / float64(l.count)),
		P50Ms: round2(percentile(buf, 0.50)),
		P95Ms: round2(percentile(buf, 0.95)),
		MaxMs: round2(l.maxMs),
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

type providerCounters struct {
	Requests int64 `json:"requests"`
	Errors   int64 `json:"errors"`
	Retries  int64 `json:"retries"`
}

type memoryOpCounters struct {
	Ops    int64 `json:"ops"`
	Errors int64 `json:"errors"`
}

// ProviderStats captures per-provider request, error, retry counts and error rate.
type ProviderStats struct {
	Requests  int64   `json:"requests"`
	Errors    int64   `json:"errors"`
	Retries   int64   `json:"retries"`
	ErrorRate float64 `json:"error_rate"`
}

// MemoryOpStats captures per-operation memory counts and failure rate.
type MemoryOpStats struct {
	Ops       int64   `json:"ops"`
	Errors    int64   `json:"errors"`
	ErrorRate float64 `json:"error_rate"`
}

// MetricsSnapshot is a point-in-time view of all Dolores observability metrics.
type MetricsSnapshot struct {
	FirstAudioLatencyMs     LatencySummary           `json:"first_audio_latency_ms"`
	STTLatencyMs            LatencySummary           `json:"stt_latency_ms"`
	LLMFirstClauseLatencyMs LatencySummary           `json:"llm_first_clause_latency_ms"`
	TTSTTFBMs               LatencySummary           `json:"tts_ttfb_ms"`
	TurnTotalLatencyMs      LatencySummary           `json:"turn_total_latency_ms"`
	BargeInToFlushMs        LatencySummary           `json:"barge_in_to_flush_ms"`
	BargeInTotal            int64                    `json:"barge_in_total"`
	FalseBargeInTotal       int64                    `json:"false_barge_in_total"`
	FalseBargeInRate        float64                  `json:"false_barge_in_rate"`
	DroppedUplinkFrames     int64                    `json:"dropped_uplink_frames_total"`
	DroppedLateChunks       int64                    `json:"dropped_late_chunks_total"`
	Providers               map[string]ProviderStats `json:"providers"`
	Memory                  map[string]MemoryOpStats `json:"memory"`
	MemoryUnpersistedWrites int64                    `json:"memory_unpersisted_writes"`
	ActiveSessions          int                      `json:"active_sessions"`
	SessionActiveTasks      map[string]int64         `json:"session_active_tasks"`
}

// Metrics collects thread-safe runtime latency, error-rate, drop, memory, and session task metrics.
type Metrics struct {
	firstAudio     latencyTracker
	sttLat         latencyTracker
	llmFirstClause latencyTracker
	ttsTTFB        latencyTracker
	turnTotal      latencyTracker
	bargeInToFlush latencyTracker

	bargeInTotal      atomic.Int64
	falseBargeInTotal atomic.Int64
	droppedUplink     atomic.Int64
	droppedLate       atomic.Int64

	provMu    sync.Mutex
	providers map[string]*providerCounters

	memMu sync.Mutex
	mem   map[string]*memoryOpCounters

	taskMu       sync.Mutex
	sessionTasks map[string]int64

	unpersistedFn    func() int64
	activeSessionsFn func() int
}

// NewMetrics constructs an empty Metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{
		providers:    make(map[string]*providerCounters),
		mem:          make(map[string]*memoryOpCounters),
		sessionTasks: make(map[string]int64),
	}
}

// SetUnpersistedProvider registers a callback returning the current count of unpersisted memory writes.
func (m *Metrics) SetUnpersistedProvider(fn func() int64) {
	if m == nil {
		return
	}
	m.provMu.Lock()
	m.unpersistedFn = fn
	m.provMu.Unlock()
}

// SetActiveSessionsProvider registers a callback returning the active agent session count.
func (m *Metrics) SetActiveSessionsProvider(fn func() int) {
	if m == nil {
		return
	}
	m.provMu.Lock()
	m.activeSessionsFn = fn
	m.provMu.Unlock()
}

func (m *Metrics) ObserveTurnLatencies(firstAudio, sttLat, llmFirstClause, ttsTTFB, total time.Duration) {
	if m == nil {
		return
	}
	if firstAudio > 0 {
		m.firstAudio.Observe(firstAudio)
	}
	if sttLat > 0 {
		m.sttLat.Observe(sttLat)
	}
	if llmFirstClause > 0 {
		m.llmFirstClause.Observe(llmFirstClause)
	}
	if ttsTTFB > 0 {
		m.ttsTTFB.Observe(ttsTTFB)
	}
	if total > 0 {
		m.turnTotal.Observe(total)
	}
}

func (m *Metrics) RecordBargeIn(toFlush time.Duration) {
	if m == nil {
		return
	}
	m.bargeInTotal.Add(1)
	if toFlush > 0 {
		m.bargeInToFlush.Observe(toFlush)
	}
}

func (m *Metrics) RecordFalseBargeIn() {
	if m == nil {
		return
	}
	m.falseBargeInTotal.Add(1)
}

func (m *Metrics) AddDroppedUplinkFrames(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.droppedUplink.Add(n)
}

func (m *Metrics) AddDroppedLateChunks(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.droppedLate.Add(n)
}

// RecordProviderCall records one logical provider call, number of retries attempted, and whether it ended in error.
func (m *Metrics) RecordProviderCall(provider string, retries int, err error) {
	if m == nil {
		return
	}
	if provider == "" {
		provider = "unknown"
	}
	m.provMu.Lock()
	c, ok := m.providers[provider]
	if !ok {
		c = &providerCounters{}
		m.providers[provider] = c
	}
	c.Requests++
	if retries > 0 {
		c.Retries += int64(retries)
	}
	if err != nil {
		c.Errors++
	}
	m.provMu.Unlock()
}

// RecordMemoryOp records a memory read/write operation and whether it failed.
func (m *Metrics) RecordMemoryOp(op string, err error) {
	if m == nil {
		return
	}
	if op == "" {
		op = "unknown"
	}
	m.memMu.Lock()
	c, ok := m.mem[op]
	if !ok {
		c = &memoryOpCounters{}
		m.mem[op] = c
	}
	c.Ops++
	if err != nil {
		c.Errors++
	}
	m.memMu.Unlock()
}

// AddSessionTask increments or decrements active background/turn tasks for a session.
func (m *Metrics) AddSessionTask(sessionID string, delta int64) {
	if m == nil || sessionID == "" {
		return
	}
	m.taskMu.Lock()
	next := m.sessionTasks[sessionID] + delta
	if next <= 0 {
		delete(m.sessionTasks, sessionID)
	} else {
		m.sessionTasks[sessionID] = next
	}
	m.taskMu.Unlock()
}

// ClearSessionTasks removes tracked task counts when a session closes.
func (m *Metrics) ClearSessionTasks(sessionID string) {
	if m == nil || sessionID == "" {
		return
	}
	m.taskMu.Lock()
	delete(m.sessionTasks, sessionID)
	m.taskMu.Unlock()
}

// Snapshot returns an immutable copy of all metrics.
func (m *Metrics) Snapshot() MetricsSnapshot {
	bargeTotal := m.bargeInTotal.Load()
	falseBarge := m.falseBargeInTotal.Load()
	falseRate := 0.0
	if bargeTotal > 0 {
		falseRate = round2(float64(falseBarge) / float64(bargeTotal))
	}

	m.provMu.Lock()
	provs := make(map[string]ProviderStats, len(m.providers))
	for k, v := range m.providers {
		errRate := 0.0
		if v.Requests > 0 {
			errRate = round2(float64(v.Errors) / float64(v.Requests))
		}
		provs[k] = ProviderStats{
			Requests:  v.Requests,
			Errors:    v.Errors,
			Retries:   v.Retries,
			ErrorRate: errRate,
		}
	}
	unpersistedFn := m.unpersistedFn
	activeSessFn := m.activeSessionsFn
	m.provMu.Unlock()

	m.memMu.Lock()
	memStats := make(map[string]MemoryOpStats, len(m.mem))
	for k, v := range m.mem {
		errRate := 0.0
		if v.Ops > 0 {
			errRate = round2(float64(v.Errors) / float64(v.Ops))
		}
		memStats[k] = MemoryOpStats{
			Ops:       v.Ops,
			Errors:    v.Errors,
			ErrorRate: errRate,
		}
	}
	m.memMu.Unlock()

	m.taskMu.Lock()
	tasks := make(map[string]int64, len(m.sessionTasks))
	for k, v := range m.sessionTasks {
		tasks[k] = v
	}
	m.taskMu.Unlock()

	var unpersisted int64
	if unpersistedFn != nil {
		unpersisted = unpersistedFn()
	}
	var activeSess int
	if activeSessFn != nil {
		activeSess = activeSessFn()
	}

	return MetricsSnapshot{
		FirstAudioLatencyMs:     m.firstAudio.Snapshot(),
		STTLatencyMs:            m.sttLat.Snapshot(),
		LLMFirstClauseLatencyMs: m.llmFirstClause.Snapshot(),
		TTSTTFBMs:               m.ttsTTFB.Snapshot(),
		TurnTotalLatencyMs:      m.turnTotal.Snapshot(),
		BargeInToFlushMs:        m.bargeInToFlush.Snapshot(),
		BargeInTotal:            bargeTotal,
		FalseBargeInTotal:       falseBarge,
		FalseBargeInRate:        falseRate,
		DroppedUplinkFrames:     m.droppedUplink.Load(),
		DroppedLateChunks:       m.droppedLate.Load(),
		Providers:               provs,
		Memory:                  memStats,
		MemoryUnpersistedWrites: unpersisted,
		ActiveSessions:          activeSess,
		SessionActiveTasks:      tasks,
	}
}

// WritePrometheus writes all metrics in Prometheus text exposition format (v0.0.4).
func (m *Metrics) WritePrometheus(w io.Writer) {
	s := m.Snapshot()

	writeLatency := func(name, help string, l LatencySummary) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s summary\n", name, help, name)
		fmt.Fprintf(w, "%s{quantile=\"0.5\"} %.2f\n", name, l.P50Ms)
		fmt.Fprintf(w, "%s{quantile=\"0.95\"} %.2f\n", name, l.P95Ms)
		fmt.Fprintf(w, "%s_sum %.2f\n", name, l.SumMs)
		fmt.Fprintf(w, "%s_count %d\n", name, l.Count)
	}

	writeLatency("dolores_first_audio_latency_ms", "Speech end to first audio packet latency in ms", s.FirstAudioLatencyMs)
	writeLatency("dolores_stt_latency_ms", "Endpoint fired to STT final transcript latency in ms", s.STTLatencyMs)
	writeLatency("dolores_llm_first_clause_latency_ms", "STT final to LLM first clause latency in ms", s.LLMFirstClauseLatencyMs)
	writeLatency("dolores_tts_ttfb_ms", "LLM first clause to TTS first PCM byte latency in ms", s.TTSTTFBMs)
	writeLatency("dolores_turn_total_latency_ms", "Total turn latency in ms", s.TurnTotalLatencyMs)
	writeLatency("dolores_barge_in_to_flush_ms", "Barge-in confirmation to playback flush latency in ms", s.BargeInToFlushMs)

	fmt.Fprintf(w, "# TYPE dolores_barge_in_total counter\ndolores_barge_in_total %d\n", s.BargeInTotal)
	fmt.Fprintf(w, "# TYPE dolores_false_barge_in_total counter\ndolores_false_barge_in_total %d\n", s.FalseBargeInTotal)
	fmt.Fprintf(w, "# TYPE dolores_false_barge_in_rate gauge\ndolores_false_barge_in_rate %.4f\n", s.FalseBargeInRate)
	fmt.Fprintf(w, "# TYPE dolores_dropped_uplink_frames_total counter\ndolores_dropped_uplink_frames_total %d\n", s.DroppedUplinkFrames)
	fmt.Fprintf(w, "# TYPE dolores_dropped_late_chunks_total counter\ndolores_dropped_late_chunks_total %d\n", s.DroppedLateChunks)
	fmt.Fprintf(w, "# TYPE dolores_memory_unpersisted_writes gauge\ndolores_memory_unpersisted_writes %d\n", s.MemoryUnpersistedWrites)
	fmt.Fprintf(w, "# TYPE dolores_active_sessions gauge\ndolores_active_sessions %d\n", s.ActiveSessions)

	provKeys := make([]string, 0, len(s.Providers))
	for k := range s.Providers {
		provKeys = append(provKeys, k)
	}
	sort.Strings(provKeys)
	if len(provKeys) > 0 {
		fmt.Fprintln(w, "# TYPE dolores_provider_requests_total counter")
		for _, k := range provKeys {
			fmt.Fprintf(w, "dolores_provider_requests_total{provider=%q} %d\n", k, s.Providers[k].Requests)
		}
		fmt.Fprintln(w, "# TYPE dolores_provider_errors_total counter")
		for _, k := range provKeys {
			fmt.Fprintf(w, "dolores_provider_errors_total{provider=%q} %d\n", k, s.Providers[k].Errors)
		}
		fmt.Fprintln(w, "# TYPE dolores_provider_retries_total counter")
		for _, k := range provKeys {
			fmt.Fprintf(w, "dolores_provider_retries_total{provider=%q} %d\n", k, s.Providers[k].Retries)
		}
	}

	memKeys := make([]string, 0, len(s.Memory))
	for k := range s.Memory {
		memKeys = append(memKeys, k)
	}
	sort.Strings(memKeys)
	if len(memKeys) > 0 {
		fmt.Fprintln(w, "# TYPE dolores_memory_ops_total counter")
		for _, k := range memKeys {
			fmt.Fprintf(w, "dolores_memory_ops_total{op=%q} %d\n", k, s.Memory[k].Ops)
		}
		fmt.Fprintln(w, "# TYPE dolores_memory_errors_total counter")
		for _, k := range memKeys {
			fmt.Fprintf(w, "dolores_memory_errors_total{op=%q} %d\n", k, s.Memory[k].Errors)
		}
	}

	if len(s.SessionActiveTasks) > 0 {
		sessKeys := make([]string, 0, len(s.SessionActiveTasks))
		for k := range s.SessionActiveTasks {
			sessKeys = append(sessKeys, k)
		}
		sort.Strings(sessKeys)
		fmt.Fprintln(w, "# TYPE dolores_session_active_tasks gauge")
		for _, k := range sessKeys {
			fmt.Fprintf(w, "dolores_session_active_tasks{session_id=%q} %d\n", k, s.SessionActiveTasks[k])
		}
	}
}

// ServeHTTP handles GET /metrics, returning JSON when requested or Prometheus text by default.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("format") == "json" || strings.Contains(r.Header.Get("Accept"), "application/json") {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(m.Snapshot())
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	m.WritePrometheus(w)
}
