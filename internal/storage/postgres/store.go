package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/feixiao/Dolores/internal/memory"
)

// Store implements memory.Store backed by PostgreSQL + pgvector.
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, dsn string, maxConns, minConns int32, autoMigrate bool) (*Store, error) {
	if autoMigrate {
		if err := Migrate(ctx, dsn); err != nil {
			return nil, err
		}
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pgx config: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	if minConns > 0 {
		cfg.MinConns = minConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) EnsureAccount(ctx context.Context, accountID string) (*memory.Account, error) {
	const q = `
INSERT INTO accounts (id)
VALUES ($1)
ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id
RETURNING id, memory_cleared_at, created_at`
	var acc memory.Account
	err := s.pool.QueryRow(ctx, q, accountID).Scan(&acc.ID, &acc.MemoryClearedAt, &acc.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("ensure account: %w", err)
	}
	return &acc, nil
}

func (s *Store) CreateSession(ctx context.Context, sess memory.Session) (*memory.Session, error) {
	if _, err := s.EnsureAccount(ctx, sess.AccountID); err != nil {
		return nil, err
	}
	if sess.Status == "" {
		sess.Status = memory.SessionStatusActive
	}
	const q = `
INSERT INTO sessions (id, account_id, room_name, status, owner_instance, lease_expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, account_id, room_name, status, owner_instance, lease_expires_at, created_at, last_active_at`
	var out memory.Session
	err := s.pool.QueryRow(ctx, q,
		sess.ID,
		sess.AccountID,
		sess.RoomName,
		sess.Status,
		sess.OwnerInstance,
		sess.LeaseExpiresAt,
	).Scan(
		&out.ID,
		&out.AccountID,
		&out.RoomName,
		&out.Status,
		&out.OwnerInstance,
		&out.LeaseExpiresAt,
		&out.CreatedAt,
		&out.LastActiveAt,
	)
	if err != nil {
		return nil, fmt.Errorf("create session: %w", err)
	}
	return &out, nil
}

func (s *Store) GetSession(ctx context.Context, accountID, sessionID string) (*memory.Session, error) {
	const q = `
SELECT id, account_id, room_name, status, owner_instance, lease_expires_at, created_at, last_active_at
FROM sessions
WHERE id = $1`
	var out memory.Session
	err := s.pool.QueryRow(ctx, q, sessionID).Scan(
		&out.ID,
		&out.AccountID,
		&out.RoomName,
		&out.Status,
		&out.OwnerInstance,
		&out.LeaseExpiresAt,
		&out.CreatedAt,
		&out.LastActiveAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, memory.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get session: %w", err)
	}
	if out.AccountID != accountID {
		return nil, memory.ErrSessionForbidden
	}
	return &out, nil
}

func (s *Store) TouchSession(ctx context.Context, accountID, sessionID, ownerInstance string, leaseUntil time.Time) error {
	var leasePtr *time.Time
	if !leaseUntil.IsZero() {
		lu := leaseUntil.UTC()
		leasePtr = &lu
	}
	const q = `
UPDATE sessions
SET last_active_at = NOW(),
    owner_instance = CASE WHEN $3 <> '' THEN $3 ELSE owner_instance END,
    lease_expires_at = COALESCE($4, lease_expires_at)
WHERE id = $1 AND account_id = $2`
	tag, err := s.pool.Exec(ctx, q, sessionID, accountID, ownerInstance, leasePtr)
	if err != nil {
		return fmt.Errorf("touch session: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyMissingSession(ctx, sessionID)
	}
	return nil
}

func (s *Store) UpdateSessionRoom(ctx context.Context, accountID, sessionID, roomName, status, ownerInstance string, leaseUntil time.Time) error {
	var leasePtr *time.Time
	if !leaseUntil.IsZero() {
		lu := leaseUntil.UTC()
		leasePtr = &lu
	}
	const q = `
UPDATE sessions
SET room_name = $3,
    status = CASE WHEN $4 <> '' THEN $4 ELSE status END,
    owner_instance = CASE WHEN $5 <> '' THEN $5 ELSE owner_instance END,
    lease_expires_at = COALESCE($6, lease_expires_at),
    last_active_at = NOW()
WHERE id = $1 AND account_id = $2`
	tag, err := s.pool.Exec(ctx, q, sessionID, accountID, roomName, status, ownerInstance, leasePtr)
	if err != nil {
		return fmt.Errorf("update session room: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyMissingSession(ctx, sessionID)
	}
	return nil
}

func (s *Store) CloseSession(ctx context.Context, accountID, sessionID string) error {
	const q = `
UPDATE sessions
SET status = $3, last_active_at = NOW()
WHERE id = $1 AND account_id = $2`
	tag, err := s.pool.Exec(ctx, q, sessionID, accountID, memory.SessionStatusClosed)
	if err != nil {
		return fmt.Errorf("close session: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyMissingSession(ctx, sessionID)
	}
	return nil
}

func (s *Store) CountActiveSessions(ctx context.Context, accountID string) (int, error) {
	const q = `SELECT COUNT(*) FROM sessions WHERE account_id = $1 AND status = $2`
	var n int
	if err := s.pool.QueryRow(ctx, q, accountID, memory.SessionStatusActive).Scan(&n); err != nil {
		return 0, fmt.Errorf("count active sessions: %w", err)
	}
	return n, nil
}

func (s *Store) DeleteSession(ctx context.Context, accountID, sessionID string) error {
	const q = `DELETE FROM sessions WHERE id = $1 AND account_id = $2`
	tag, err := s.pool.Exec(ctx, q, sessionID, accountID)
	if err != nil {
		return fmt.Errorf("delete session: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyMissingSession(ctx, sessionID)
	}
	return nil
}

func (s *Store) AppendTurn(ctx context.Context, t memory.Turn) error {
	const q = `
INSERT INTO turns (session_id, account_id, turn_seq, role, text, status)
SELECT s.id, s.account_id, $3, $4, $5, $6
FROM sessions s
WHERE s.id = $1 AND s.account_id = $2
ON CONFLICT (session_id, turn_seq, role) DO NOTHING`
	if _, err := s.pool.Exec(ctx, q, t.SessionID, t.AccountID, t.TurnSeq, t.Role, t.Text, t.Status); err != nil {
		return fmt.Errorf("append turn: %w", err)
	}
	return nil
}

func (s *Store) ListTurns(ctx context.Context, accountID, sessionID string) ([]memory.Turn, error) {
	const q = `
SELECT session_id, account_id, turn_seq, role, text, status, created_at
FROM turns
WHERE account_id = $1 AND session_id = $2
ORDER BY turn_seq ASC, role DESC`
	rows, err := s.pool.Query(ctx, q, accountID, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list turns: %w", err)
	}
	defer rows.Close()

	var out []memory.Turn
	for rows.Next() {
		var t memory.Turn
		if err := rows.Scan(&t.SessionID, &t.AccountID, &t.TurnSeq, &t.Role, &t.Text, &t.Status, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan turn: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) UpsertSummary(ctx context.Context, sum memory.SessionSummary) error {
	const q = `
INSERT INTO session_summaries (session_id, account_id, summary, covers_until_seq, updated_at)
SELECT s.id, s.account_id, $3, $4, NOW()
FROM sessions s
WHERE s.id = $1 AND s.account_id = $2
ON CONFLICT (session_id) DO UPDATE
SET summary = EXCLUDED.summary,
    covers_until_seq = EXCLUDED.covers_until_seq,
    updated_at = NOW()`
	tag, err := s.pool.Exec(ctx, q, sum.SessionID, sum.AccountID, sum.Summary, sum.CoversUntilSeq)
	if err != nil {
		return fmt.Errorf("upsert summary: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyMissingSession(ctx, sum.SessionID)
	}
	return nil
}

func (s *Store) GetSummary(ctx context.Context, accountID, sessionID string) (*memory.SessionSummary, error) {
	const q = `
SELECT session_id, account_id, summary, covers_until_seq, updated_at
FROM session_summaries
WHERE account_id = $1 AND session_id = $2`
	var sum memory.SessionSummary
	err := s.pool.QueryRow(ctx, q, accountID, sessionID).Scan(
		&sum.SessionID, &sum.AccountID, &sum.Summary, &sum.CoversUntilSeq, &sum.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, memory.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get summary: %w", err)
	}
	return &sum, nil
}

func (s *Store) ClearAccountMemory(ctx context.Context, accountID string, clearedAt time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin clear memory: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `
INSERT INTO accounts (id, memory_cleared_at)
VALUES ($1, $2)
ON CONFLICT (id) DO UPDATE SET memory_cleared_at = EXCLUDED.memory_cleared_at`,
		accountID, clearedAt.UTC(),
	); err != nil {
		return fmt.Errorf("update memory_cleared_at: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM memory_facts WHERE account_id = $1`, accountID); err != nil {
		return fmt.Errorf("delete memory_facts: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit clear memory: %w", err)
	}
	return nil
}

func (s *Store) ListFacts(ctx context.Context, accountID string, limit int) ([]memory.MemoryFact, error) {
	if limit <= 0 {
		limit = 20
	}
	const q = `
SELECT id, account_id, category, content, confidence, COALESCE(source_session_id, ''), source_turn_seq, created_at, updated_at
FROM memory_facts
WHERE account_id = $1
ORDER BY updated_at DESC
LIMIT $2`
	rows, err := s.pool.Query(ctx, q, accountID, limit)
	if err != nil {
		return nil, fmt.Errorf("list facts: %w", err)
	}
	defer rows.Close()

	var out []memory.MemoryFact
	for rows.Next() {
		var f memory.MemoryFact
		if err := rows.Scan(
			&f.ID, &f.AccountID, &f.Category, &f.Content,
			&f.Confidence, &f.SourceSessionID, &f.SourceTurnSeq,
			&f.CreatedAt, &f.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan fact: %w", err)
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func formatPGVector(v []float32) *string {
	if len(v) == 0 {
		return nil
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, f := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', 7, 32))
	}
	b.WriteByte(']')
	s := b.String()
	return &s
}

func (s *Store) UpsertFact(ctx context.Context, f memory.MemoryFact, extractedAt time.Time) (bool, error) {
	acc, err := s.EnsureAccount(ctx, f.AccountID)
	if err != nil {
		return false, err
	}
	if !extractedAt.IsZero() && !acc.MemoryClearedAt.IsZero() && extractedAt.Before(acc.MemoryClearedAt) {
		return false, nil
	}
	if f.Confidence <= 0 {
		f.Confidence = 1.0
	}
	vecStr := formatPGVector(f.Embedding)
	const q = `
INSERT INTO memory_facts (id, account_id, category, content, embedding, confidence, source_session_id, source_turn_seq, updated_at)
SELECT $1, a.id, $3, $4, $5::vector, $6, NULLIF($7, ''), $8, NOW()
FROM accounts a
WHERE a.id = $2 AND a.memory_cleared_at <= $9
ON CONFLICT (id) DO UPDATE
SET category = EXCLUDED.category,
    content = EXCLUDED.content,
    embedding = COALESCE(EXCLUDED.embedding, memory_facts.embedding),
    confidence = EXCLUDED.confidence,
    source_session_id = EXCLUDED.source_session_id,
    source_turn_seq = EXCLUDED.source_turn_seq,
    updated_at = NOW()
WHERE memory_facts.account_id = EXCLUDED.account_id`
	ts := extractedAt.UTC()
	if extractedAt.IsZero() {
		ts = time.Now().UTC()
	}
	tag, err := s.pool.Exec(ctx, q,
		f.ID, f.AccountID, f.Category, f.Content, vecStr,
		f.Confidence, f.SourceSessionID, f.SourceTurnSeq, ts,
	)
	if err != nil {
		return false, fmt.Errorf("upsert fact: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func (s *Store) DeleteFact(ctx context.Context, accountID, factID string) error {
	const q = `DELETE FROM memory_facts WHERE account_id = $1 AND id = $2`
	if _, err := s.pool.Exec(ctx, q, accountID, factID); err != nil {
		return fmt.Errorf("delete fact: %w", err)
	}
	return nil
}

func (s *Store) SearchFacts(ctx context.Context, accountID string, queryEmbedding []float32, topK int, minSimilarity float64) ([]memory.MemoryFact, error) {
	if topK <= 0 {
		topK = 5
	}
	if len(queryEmbedding) == 0 {
		const q = `
SELECT id, account_id, category, content, confidence, COALESCE(source_session_id, ''), source_turn_seq, created_at, updated_at
FROM memory_facts
WHERE account_id = $1
ORDER BY confidence DESC, updated_at DESC
LIMIT $2`
		rows, err := s.pool.Query(ctx, q, accountID, topK)
		if err != nil {
			return nil, fmt.Errorf("search facts fallback: %w", err)
		}
		defer rows.Close()
		return scanFacts(rows)
	}

	vecStr := formatPGVector(queryEmbedding)
	const q = `
SELECT id, account_id, category, content, confidence, COALESCE(source_session_id, ''), source_turn_seq, created_at, updated_at
FROM memory_facts
WHERE account_id = $1
  AND embedding IS NOT NULL
  AND (1 - (embedding <=> $2::vector)) >= $3
ORDER BY embedding <=> $2::vector ASC
LIMIT $4`
	rows, err := s.pool.Query(ctx, q, accountID, *vecStr, minSimilarity, topK)
	if err != nil {
		return nil, fmt.Errorf("search facts vector: %w", err)
	}
	defer rows.Close()
	return scanFacts(rows)
}

func scanFacts(rows pgx.Rows) ([]memory.MemoryFact, error) {
	var out []memory.MemoryFact
	for rows.Next() {
		var f memory.MemoryFact
		if err := rows.Scan(
			&f.ID, &f.AccountID, &f.Category, &f.Content,
			&f.Confidence, &f.SourceSessionID, &f.SourceTurnSeq,
			&f.CreatedAt, &f.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan fact: %w", err)
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func (s *Store) classifyMissingSession(ctx context.Context, sessionID string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE id = $1)`, sessionID).Scan(&exists); err != nil {
		return fmt.Errorf("check session existence: %w", err)
	}
	if exists {
		return memory.ErrSessionForbidden
	}
	return memory.ErrNotFound
}
