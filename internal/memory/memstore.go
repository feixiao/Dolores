package memory

import (
	"context"
	"sort"
	"sync"
	"time"
)

// MemStore is a thread-safe in-memory implementation of Store for unit/integration tests and dev mode.
type MemStore struct {
	mu        sync.RWMutex
	accounts  map[string]Account
	sessions  map[string]Session
	turns     map[string][]Turn
	summaries map[string]SessionSummary
	facts     map[string][]MemoryFact
}

func NewMemStore() *MemStore {
	return &MemStore{
		accounts:  make(map[string]Account),
		sessions:  make(map[string]Session),
		turns:     make(map[string][]Turn),
		summaries: make(map[string]SessionSummary),
		facts:     make(map[string][]MemoryFact),
	}
}

func (m *MemStore) Ping(context.Context) error { return nil }
func (m *MemStore) Close()                     {}

func (m *MemStore) EnsureAccount(_ context.Context, accountID string) (*Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if acc, ok := m.accounts[accountID]; ok {
		return &acc, nil
	}
	acc := Account{
		ID:              accountID,
		MemoryClearedAt: time.Unix(0, 0).UTC(),
		CreatedAt:       time.Now().UTC(),
	}
	m.accounts[accountID] = acc
	return &acc, nil
}

func (m *MemStore) CreateSession(_ context.Context, s Session) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.accounts[s.AccountID]; !ok {
		m.accounts[s.AccountID] = Account{
			ID:              s.AccountID,
			MemoryClearedAt: time.Unix(0, 0).UTC(),
			CreatedAt:       time.Now().UTC(),
		}
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.LastActiveAt.IsZero() {
		s.LastActiveAt = now
	}
	if s.Status == "" {
		s.Status = SessionStatusActive
	}
	m.sessions[s.ID] = s
	copyS := s
	return &copyS, nil
}

func (m *MemStore) GetSession(_ context.Context, accountID, sessionID string) (*Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	if s.AccountID != accountID {
		return nil, ErrSessionForbidden
	}
	copyS := s
	return &copyS, nil
}

func (m *MemStore) TouchSession(_ context.Context, accountID, sessionID, ownerInstance string, leaseUntil time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != accountID {
		return ErrSessionForbidden
	}
	s.LastActiveAt = time.Now().UTC()
	if ownerInstance != "" {
		s.OwnerInstance = ownerInstance
	}
	if !leaseUntil.IsZero() {
		lu := leaseUntil.UTC()
		s.LeaseExpiresAt = &lu
	}
	m.sessions[sessionID] = s
	return nil
}

func (m *MemStore) UpdateSessionRoom(_ context.Context, accountID, sessionID, roomName, status, ownerInstance string, leaseUntil time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != accountID {
		return ErrSessionForbidden
	}
	s.RoomName = roomName
	if status != "" {
		s.Status = status
	}
	if ownerInstance != "" {
		s.OwnerInstance = ownerInstance
	}
	if !leaseUntil.IsZero() {
		lu := leaseUntil.UTC()
		s.LeaseExpiresAt = &lu
	}
	s.LastActiveAt = time.Now().UTC()
	m.sessions[sessionID] = s
	return nil
}

func (m *MemStore) CloseSession(_ context.Context, accountID, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != accountID {
		return ErrSessionForbidden
	}
	s.Status = SessionStatusClosed
	s.LastActiveAt = time.Now().UTC()
	m.sessions[sessionID] = s
	return nil
}

func (m *MemStore) CountActiveSessions(_ context.Context, accountID string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, s := range m.sessions {
		if s.AccountID == accountID && s.Status == SessionStatusActive {
			count++
		}
	}
	return count, nil
}

func (m *MemStore) DeleteSession(_ context.Context, accountID, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != accountID {
		return ErrSessionForbidden
	}
	delete(m.sessions, sessionID)
	delete(m.turns, sessionID)
	delete(m.summaries, sessionID)
	return nil
}

func (m *MemStore) AppendTurn(_ context.Context, t Turn) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[t.SessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != t.AccountID {
		return ErrSessionForbidden
	}
	for _, existing := range m.turns[t.SessionID] {
		if existing.TurnSeq == t.TurnSeq && existing.Role == t.Role {
			return nil // idempotent on (session_id, turn_seq, role)
		}
	}
	if t.CreatedAt.IsZero() {
		t.CreatedAt = time.Now().UTC()
	}
	m.turns[t.SessionID] = append(m.turns[t.SessionID], t)
	return nil
}

func (m *MemStore) ListTurns(_ context.Context, accountID, sessionID string) ([]Turn, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	if s.AccountID != accountID {
		return nil, ErrSessionForbidden
	}
	list := append([]Turn(nil), m.turns[sessionID]...)
	sort.Slice(list, func(i, j int) bool {
		if list[i].TurnSeq != list[j].TurnSeq {
			return list[i].TurnSeq < list[j].TurnSeq
		}
		return list[i].Role > list[j].Role // user before assistant
	})
	return list, nil
}

func (m *MemStore) UpsertSummary(_ context.Context, sum SessionSummary) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.sessions[sum.SessionID]
	if !ok {
		return ErrNotFound
	}
	if s.AccountID != sum.AccountID {
		return ErrSessionForbidden
	}
	if sum.UpdatedAt.IsZero() {
		sum.UpdatedAt = time.Now().UTC()
	}
	m.summaries[sum.SessionID] = sum
	return nil
}

func (m *MemStore) GetSummary(_ context.Context, accountID, sessionID string) (*SessionSummary, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	if s.AccountID != accountID {
		return nil, ErrSessionForbidden
	}
	sum, ok := m.summaries[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	copySum := sum
	return &copySum, nil
}

func (m *MemStore) ClearAccountMemory(_ context.Context, accountID string, clearedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[accountID]
	if !ok {
		acc = Account{ID: accountID, CreatedAt: time.Now().UTC()}
	}
	acc.MemoryClearedAt = clearedAt.UTC()
	m.accounts[accountID] = acc
	delete(m.facts, accountID)
	return nil
}

func (m *MemStore) ListFacts(_ context.Context, accountID string, limit int) ([]MemoryFact, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	src := m.facts[accountID]
	if limit > 0 && len(src) > limit {
		src = src[:limit]
	}
	out := make([]MemoryFact, len(src))
	copy(out, src)
	return out, nil
}
