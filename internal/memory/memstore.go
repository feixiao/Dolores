package memory

import (
	"context"
	"math"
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

func (m *MemStore) UpsertFact(_ context.Context, f MemoryFact, extractedAt time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	acc, ok := m.accounts[f.AccountID]
	if !ok {
		acc = Account{
			ID:              f.AccountID,
			MemoryClearedAt: time.Unix(0, 0).UTC(),
			CreatedAt:       time.Now().UTC(),
		}
		m.accounts[f.AccountID] = acc
	}
	if !extractedAt.IsZero() && !acc.MemoryClearedAt.IsZero() && extractedAt.Before(acc.MemoryClearedAt) {
		return false, nil
	}
	now := time.Now().UTC()
	if f.CreatedAt.IsZero() {
		f.CreatedAt = now
	}
	f.UpdatedAt = now
	if f.Confidence <= 0 {
		f.Confidence = 1.0
	}

	facts := m.facts[f.AccountID]
	for i := range facts {
		if facts[i].ID == f.ID {
			f.CreatedAt = facts[i].CreatedAt
			facts[i] = f
			m.facts[f.AccountID] = facts
			return true, nil
		}
	}
	m.facts[f.AccountID] = append(facts, f)
	return true, nil
}

func (m *MemStore) DeleteFact(_ context.Context, accountID, factID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	facts := m.facts[accountID]
	for i := range facts {
		if facts[i].ID == factID {
			m.facts[accountID] = append(facts[:i], facts[i+1:]...)
			return nil
		}
	}
	return nil
}

func (m *MemStore) SearchFacts(_ context.Context, accountID string, queryEmbedding []float32, topK int, minSimilarity float64) ([]MemoryFact, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if topK <= 0 {
		topK = 5
	}
	src := m.facts[accountID]
	if len(src) == 0 {
		return nil, nil
	}

	if len(queryEmbedding) == 0 {
		out := make([]MemoryFact, len(src))
		copy(out, src)
		sort.Slice(out, func(i, j int) bool {
			if out[i].Confidence != out[j].Confidence {
				return out[i].Confidence > out[j].Confidence
			}
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		})
		if len(out) > topK {
			out = out[:topK]
		}
		return out, nil
	}

	type scored struct {
		fact MemoryFact
		sim  float64
	}
	var matches []scored
	for _, f := range src {
		if len(f.Embedding) == 0 || len(f.Embedding) != len(queryEmbedding) {
			continue
		}
		sim := CosineSimilarity(queryEmbedding, f.Embedding)
		if sim >= minSimilarity {
			matches = append(matches, scored{fact: f, sim: sim})
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].sim != matches[j].sim {
			return matches[i].sim > matches[j].sim
		}
		return matches[i].fact.UpdatedAt.After(matches[j].fact.UpdatedAt)
	})
	if len(matches) > topK {
		matches = matches[:topK]
	}
	out := make([]MemoryFact, len(matches))
	for i, s := range matches {
		out[i] = s.fact
	}
	return out, nil
}

// CosineSimilarity computes cosine similarity between two equal-length float32 vectors.
func CosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, na, nb float64
	for i := range a {
		fa, fb := float64(a[i]), float64(b[i])
		dot += fa * fb
		na += fa * fa
		nb += fb * fb
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}
