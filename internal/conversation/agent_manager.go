package conversation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
)

type WorkerConfig struct {
	AccountID   string
	SessionID   string
	RoomName    string
	LiveKitURL  string
	AgentToken  string
	SampleRate  int
	Channels    int
	FrameDuration time.Duration
	VADThreshold float64
	IdleTimeout time.Duration
	Logger      *slog.Logger
	Ready       func()
}

// WorkerFunction is the function type for workers.
type WorkerFunction func(ctx context.Context, cfg WorkerConfig) error

// WorkerFunc is the function type for workers (alias for WorkerFunction).
type WorkerFunc = WorkerFunction

type managedAgent struct {
	accountID string
	sessionID string
	roomName  string
	cancel    context.CancelFunc
	done      chan struct{}
}

// AgentManager dispatches and supervises in-process Agent workers per session.
type AgentManager struct {
	lkURL       string
	minter      *livekit.TokenMinter
	store       memory.Store
	idleTimeout time.Duration
	workerFn    WorkerFunc
	logger      *slog.Logger

	mu     sync.Mutex
	agents map[string]*managedAgent
}

func NewAgentManager(
	lkURL string,
	minter *livekit.TokenMinter,
	store memory.Store,
	idleTimeout time.Duration,
	workerFn WorkerFunc,
	logger *slog.Logger,
) *AgentManager {
	if idleTimeout <= 0 {
		idleTimeout = 5 * time.Minute
	}
	if logger == nil {
		logger = slog.Default()
	}
	if workerFn == nil {
		workerFn = EchoWorker
	}
	return &AgentManager{
		lkURL:       lkURL,
		minter:      minter,
		store:       store,
		idleTimeout: idleTimeout,
		workerFn:    workerFn,
		logger:      logger,
		agents:      make(map[string]*managedAgent),
	}
}

// EnsureAgent guarantees an Agent worker is connected to roomName for sessionID,
// waiting until the worker reports ready (connected and track published) or fails.
func (m *AgentManager) EnsureAgent(ctx context.Context, accountID, sessionID, roomName string) error {
	m.mu.Lock()
	existing, ok := m.agents[sessionID]
	if ok && existing.roomName == roomName {
		m.mu.Unlock()
		return nil
	}
	if ok {
		// Replacing agent for a new room (e.g. session resumed into a fresh room).
		delete(m.agents, sessionID)
		m.mu.Unlock()
		existing.cancel()
		<-existing.done
	} else {
		m.mu.Unlock()
	}

	token, _, err := m.minter.MintAgentToken(roomName, accountID, sessionID)
	if err != nil {
		return fmt.Errorf("mint agent token: %w", err)
	}

	workerCtx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	errCh := make(chan error, 1)
	doneCh := make(chan struct{})
	var readyOnce sync.Once

	ma := &managedAgent{
		accountID: accountID,
		sessionID: sessionID,
		roomName:  roomName,
		cancel:    cancel,
		done:      doneCh,
	}

	m.mu.Lock()
	// Re-check in case another concurrent EnsureAgent won the race.
	if cur, exists := m.agents[sessionID]; exists && cur.roomName == roomName {
		m.mu.Unlock()
		cancel()
		return nil
	}
	m.agents[sessionID] = ma
	m.mu.Unlock()

	go func() {
		defer close(doneCh)
		err := m.workerFn(workerCtx, WorkerConfig{
			AccountID:   accountID,
			SessionID:   sessionID,
			RoomName:    roomName,
			LiveKitURL:  m.lkURL,
			AgentToken:  token,
			IdleTimeout: m.idleTimeout,
			Logger:      m.logger.With("session_id", sessionID, "room", roomName),
			Ready: func() {
				readyOnce.Do(func() { close(readyCh) })
			},
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			m.logger.Warn("agent worker exited with error", "session_id", sessionID, "err", err)
		}
		select {
		case errCh <- err:
		default:
		}

		// Check whether we are still the registered agent for this session.
		m.mu.Lock()
		cur, exists := m.agents[sessionID]
		isCurrent := exists && cur == ma
		m.mu.Unlock()

		// If the worker exited on its own (e.g. idle timeout), close the session in store
		// BEFORE removing from the active map so observers see a consistent closed state.
		if isCurrent && workerCtx.Err() == nil && m.store != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = m.store.CloseSession(closeCtx, accountID, sessionID)
			closeCancel()
		}

		if isCurrent {
			m.mu.Lock()
			if cur, exists := m.agents[sessionID]; exists && cur == ma {
				delete(m.agents, sessionID)
			}
			m.mu.Unlock()
		}
	}()

	select {
	case <-readyCh:
		return nil
	case err := <-errCh:
		cancel()
		<-doneCh
		if err == nil {
			return errors.New("agent worker exited before becoming ready")
		}
		return fmt.Errorf("agent startup: %w", err)
	case <-ctx.Done():
		cancel()
		<-doneCh
		return ctx.Err()
	}
}

func (m *AgentManager) HasActiveAgent(sessionID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.agents[sessionID]
	return ok
}

func (m *AgentManager) Stop(sessionID string) {
	m.mu.Lock()
	ma, ok := m.agents[sessionID]
	if ok {
		delete(m.agents, sessionID)
	}
	m.mu.Unlock()
	if ok {
		ma.cancel()
		<-ma.done
	}
}

func (m *AgentManager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.agents)
}

func (m *AgentManager) Shutdown(ctx context.Context) {
	m.mu.Lock()
	list := make([]*managedAgent, 0, len(m.agents))
	for id, ma := range m.agents {
		list = append(list, ma)
		delete(m.agents, id)
	}
	m.mu.Unlock()

	for _, ma := range list {
		ma.cancel()
	}
	for _, ma := range list {
		select {
		case <-ma.done:
		case <-ctx.Done():
			return
		}
	}
}
