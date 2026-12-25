package memory

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/feixiao/Dolores/internal/observability"
)

type retryOpKind int

const (
	retryAppendTurn retryOpKind = iota
	retryUpsertSummary
	retryUpsertFact
)

type pendingWrite struct {
	kind        retryOpKind
	turn        Turn
	summary     SessionSummary
	fact        MemoryFact
	extractedAt time.Time
}

// ResilientStore wraps a Store with a bounded retry queue for turn/summary/fact writes.
// When the backing database (e.g. PostgreSQL) is temporarily unavailable, failed writes
// are queued, Unpersisted() becomes true, and a background loop retries until flushed.
type ResilientStore struct {
	Store
	maxQueue      int
	retryInterval time.Duration
	logger        *slog.Logger
	metrics       *observability.Metrics

	mu          sync.Mutex
	queue       []pendingWrite
	dropped     atomic.Int64
	unpersisted atomic.Bool

	stopCh chan struct{}
	doneCh chan struct{}
	closed atomic.Bool
}

// ResilientConfig configures ResilientStore.
type ResilientConfig struct {
	MaxQueue      int
	RetryInterval time.Duration
	Logger        *slog.Logger
	Metrics       *observability.Metrics
}

// NewResilientStore wraps inner with bounded async retry on write failures.
func NewResilientStore(inner Store, cfg ResilientConfig) *ResilientStore {
	if cfg.MaxQueue <= 0 {
		cfg.MaxQueue = 256
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	r := &ResilientStore{
		Store:         inner,
		maxQueue:      cfg.MaxQueue,
		retryInterval: cfg.RetryInterval,
		logger:        cfg.Logger,
		metrics:       cfg.Metrics,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	if r.metrics != nil {
		r.metrics.SetUnpersistedProvider(func() int64 {
			return int64(r.PendingCount())
		})
	}
	go r.retryLoop()
	return r
}

// Unpersisted reports whether there are buffered writes awaiting persistence.
func (r *ResilientStore) Unpersisted() bool {
	return r.unpersisted.Load()
}

// PendingCount returns the number of queued writes waiting for retry.
func (r *ResilientStore) PendingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.queue)
}

// DroppedWrites returns the count of oldest writes dropped because the bounded queue filled.
func (r *ResilientStore) DroppedWrites() int64 {
	return r.dropped.Load()
}

func (r *ResilientStore) AppendTurn(ctx context.Context, t Turn) error {
	err := r.Store.AppendTurn(ctx, t)
	r.metrics.RecordMemoryOp("append_turn", err)
	if err != nil {
		r.enqueue(pendingWrite{kind: retryAppendTurn, turn: t}, err)
		return err
	}
	return nil
}

func (r *ResilientStore) UpsertSummary(ctx context.Context, s SessionSummary) error {
	err := r.Store.UpsertSummary(ctx, s)
	r.metrics.RecordMemoryOp("upsert_summary", err)
	if err != nil {
		r.enqueue(pendingWrite{kind: retryUpsertSummary, summary: s}, err)
		return err
	}
	return nil
}

func (r *ResilientStore) UpsertFact(ctx context.Context, f MemoryFact, extractedAt time.Time) (bool, error) {
	ok, err := r.Store.UpsertFact(ctx, f, extractedAt)
	r.metrics.RecordMemoryOp("upsert_fact", err)
	if err != nil {
		r.enqueue(pendingWrite{kind: retryUpsertFact, fact: f, extractedAt: extractedAt}, err)
		return false, err
	}
	return ok, nil
}

func (r *ResilientStore) enqueue(item pendingWrite, cause error) {
	r.mu.Lock()
	if len(r.queue) >= r.maxQueue {
		// Drop oldest to keep queue bounded
		r.queue = r.queue[1:]
		r.dropped.Add(1)
	}
	r.queue = append(r.queue, item)
	qlen := len(r.queue)
	r.unpersisted.Store(true)
	r.mu.Unlock()

	r.logger.Warn("memory store unavailable; queued write (unpersisted)",
		"pending", qlen,
		"dropped", r.dropped.Load(),
		"err", cause,
	)
}

// Flush attempts to persist all queued writes in FIFO order, stopping on the first failure.
func (r *ResilientStore) Flush(ctx context.Context) error {
	for {
		r.mu.Lock()
		if len(r.queue) == 0 {
			r.unpersisted.Store(false)
			r.mu.Unlock()
			return nil
		}
		item := r.queue[0]
		r.mu.Unlock()

		var err error
		switch item.kind {
		case retryAppendTurn:
			err = r.Store.AppendTurn(ctx, item.turn)
		case retryUpsertSummary:
			err = r.Store.UpsertSummary(ctx, item.summary)
		case retryUpsertFact:
			_, err = r.Store.UpsertFact(ctx, item.fact, item.extractedAt)
		}
		if err != nil {
			return err
		}

		r.mu.Lock()
		if len(r.queue) > 0 {
			r.queue = r.queue[1:]
		}
		if len(r.queue) == 0 {
			r.unpersisted.Store(false)
		}
		r.mu.Unlock()
	}
}

func (r *ResilientStore) retryLoop() {
	defer close(r.doneCh)
	ticker := time.NewTicker(r.retryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			if !r.unpersisted.Load() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = r.Flush(ctx)
			cancel()
		}
	}
}

// Close stops the retry loop, performs one final best-effort flush, and closes the inner Store.
func (r *ResilientStore) Close() {
	if r.closed.CompareAndSwap(false, true) {
		close(r.stopCh)
		<-r.doneCh
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = r.Flush(ctx)
		cancel()
		r.Store.Close()
	}
}
