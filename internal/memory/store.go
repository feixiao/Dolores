package memory

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrSessionForbidden = errors.New("session belongs to another account")
	ErrSessionExpired   = errors.New("session retention window expired")
)

const (
	SessionStatusActive  = "active"
	SessionStatusClosed  = "closed"
	SessionStatusExpired = "expired"

	TurnStatusComplete    = "complete"
	TurnStatusInterrupted = "interrupted"
)

type Account struct {
	ID              string
	MemoryClearedAt time.Time
	CreatedAt       time.Time
}

type Session struct {
	ID             string
	AccountID      string
	RoomName       string
	Status         string
	OwnerInstance  string
	LeaseExpiresAt *time.Time
	CreatedAt      time.Time
	LastActiveAt   time.Time
}

type Turn struct {
	SessionID string
	AccountID string
	TurnSeq   int
	Role      string
	Text      string
	Status    string
	CreatedAt time.Time
}

type SessionSummary struct {
	SessionID      string
	AccountID      string
	Summary        string
	CoversUntilSeq int
	UpdatedAt      time.Time
}

type MemoryFact struct {
	ID              string
	AccountID       string
	Category        string
	Content         string
	Embedding       []float32
	Confidence      float64
	SourceSessionID string
	SourceTurnSeq   int
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// Store defines the persistence contract for accounts, sessions, turns, summaries, and long-term facts.
// All session/turn/memory reads and writes are strictly scoped by account_id.
type Store interface {
	Ping(ctx context.Context) error
	Close()

	EnsureAccount(ctx context.Context, accountID string) (*Account, error)
	CreateSession(ctx context.Context, s Session) (*Session, error)
	GetSession(ctx context.Context, accountID, sessionID string) (*Session, error)
	TouchSession(ctx context.Context, accountID, sessionID string, ownerInstance string, leaseUntil time.Time) error
	UpdateSessionRoom(ctx context.Context, accountID, sessionID, roomName, status, ownerInstance string, leaseUntil time.Time) error
	CloseSession(ctx context.Context, accountID, sessionID string) error
	CountActiveSessions(ctx context.Context, accountID string) (int, error)
	DeleteSession(ctx context.Context, accountID, sessionID string) error

	AppendTurn(ctx context.Context, t Turn) error
	ListTurns(ctx context.Context, accountID, sessionID string) ([]Turn, error)

	UpsertSummary(ctx context.Context, s SessionSummary) error
	GetSummary(ctx context.Context, accountID, sessionID string) (*SessionSummary, error)

	ClearAccountMemory(ctx context.Context, accountID string, clearedAt time.Time) error
	ListFacts(ctx context.Context, accountID string, limit int) ([]MemoryFact, error)
	// UpsertFact inserts or updates a long-term memory fact if extractedAt is not older than
	// the account's memory_cleared_at watermark. Returns (false, nil) when skipped due to watermark.
	UpsertFact(ctx context.Context, f MemoryFact, extractedAt time.Time) (bool, error)
	DeleteFact(ctx context.Context, accountID, factID string) error
	// SearchFacts retrieves up to topK facts for accountID with cosine similarity >= minSimilarity.
	// When queryEmbedding is empty, degrades to ordering by confidence and recency.
	SearchFacts(ctx context.Context, accountID string, queryEmbedding []float32, topK int, minSimilarity float64) ([]MemoryFact, error)
}
