package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/feixiao/Dolores/internal/config"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
	"github.com/feixiao/Dolores/internal/observability"
)

// AgentDispatcher manages in-process LiveKit Agent workers per session.
type AgentDispatcher interface {
	EnsureAgent(ctx context.Context, accountID, sessionID, roomName string) error
	HasActiveAgent(sessionID string) bool
	Stop(sessionID string)
	ActiveCount() int
}

type Server struct {
	cfg        *config.Config
	store      memory.Store
	auth       Authenticator
	minter     *livekit.TokenMinter
	dispatcher AgentDispatcher
	limiter    *AccountRateLimiter
	metrics    *observability.Metrics
	logger     *slog.Logger
	mux        *http.ServeMux
}

func NewServer(
	cfg *config.Config,
	store memory.Store,
	auth Authenticator,
	minter *livekit.TokenMinter,
	dispatcher AgentDispatcher,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	m := observability.NewMetrics()
	if dispatcher != nil {
		m.SetActiveSessionsProvider(dispatcher.ActiveCount)
	}
	s := &Server{
		cfg:        cfg,
		store:      store,
		auth:       auth,
		minter:     minter,
		dispatcher: dispatcher,
		limiter:    NewAccountRateLimiter(cfg.Session.CreateRateLimitPerMin, cfg.Session.CreateRateLimitBurst),
		metrics:    m,
		logger:     logger,
		mux:        http.NewServeMux(),
	}
	s.routes()
	return s
}

// SetMetrics replaces the metrics registry exposed at GET /metrics.
func (s *Server) SetMetrics(m *observability.Metrics) {
	if m == nil {
		return
	}
	if s.dispatcher != nil {
		m.SetActiveSessionsProvider(s.dispatcher.ActiveCount)
	}
	s.metrics = m
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /auth/token", s.handleAuthToken)
	s.mux.HandleFunc("POST /sessions", s.requireAuth(s.handleCreateOrResumeSession))
	s.mux.HandleFunc("POST /sessions/{id}/token", s.requireAuth(s.handleRenewSessionToken))
	s.mux.HandleFunc("DELETE /sessions/{id}", s.requireAuth(s.handleDeleteSession))
	s.mux.HandleFunc("DELETE /memory", s.requireAuth(s.handleDeleteMemory))
}

type authedHandler func(w http.ResponseWriter, r *http.Request, id Identity)

func (s *Server) requireAuth(next authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := bearerToken(r)
		if tok == "" {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing bearer access token")
			return
		}
		ident, err := s.auth.VerifyAccessToken(r.Context(), tok)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or expired access token")
			return
		}
		next(w, r, ident)
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metrics == nil {
		writeError(w, http.StatusNotFound, "metrics_disabled", "metrics not configured")
		return
	}
	s.metrics.ServeHTTP(w, r)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":  "degraded",
			"storage": "unavailable",
		})
		return
	}
	agents := 0
	if s.dispatcher != nil {
		agents = s.dispatcher.ActiveCount()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"storage":       "ok",
		"active_agents": agents,
	})
}

func (s *Server) handleAuthToken(w http.ResponseWriter, r *http.Request) {
	rawKey := bearerToken(r)
	if rawKey == "" {
		var body struct {
			APIKey string `json:"api_key"`
		}
		if err := decodeOptionalJSON(r.Body, &body); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
			return
		}
		rawKey = strings.TrimSpace(body.APIKey)
	}
	tok, err := s.auth.ExchangeAPIKey(r.Context(), rawKey)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid API key")
		return
	}
	if _, err := s.store.EnsureAccount(r.Context(), tok.AccountID); err != nil {
		s.logger.Error("ensure account failed", "account_id", tok.AccountID, "err", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "failed to initialize account")
		return
	}
	writeJSON(w, http.StatusOK, tok)
}

type createSessionReq struct {
	SessionID string `json:"session_id,omitempty"`
}

type sessionResponse struct {
	SessionID    string    `json:"session_id"`
	RoomName     string    `json:"room_name"`
	LiveKitURL   string    `json:"livekit_url"`
	LiveKitToken string    `json:"livekit_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	Resumed      bool      `json:"resumed"`
}

func (s *Server) handleCreateOrResumeSession(w http.ResponseWriter, r *http.Request, ident Identity) {
	var req createSessionReq
	if err := decodeOptionalJSON(r.Body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body")
		return
	}
	req.SessionID = strings.TrimSpace(req.SessionID)

	ctx := r.Context()
	now := time.Now().UTC()
	leaseUntil := now.Add(s.cfg.Session.RetentionWindow)

	var sess *memory.Session
	resumed := false

	if req.SessionID != "" {
		existing, err := s.store.GetSession(ctx, ident.AccountID, req.SessionID)
		switch {
		case errors.Is(err, memory.ErrSessionForbidden):
			writeError(w, http.StatusForbidden, "forbidden", "session belongs to another account")
			return
		case errors.Is(err, memory.ErrNotFound):
			if s.cfg.Session.ResumeMismatchPolicy != "create_new" {
				writeError(w, http.StatusNotFound, "session_not_found", "session not found")
				return
			}
		case err != nil:
			s.logger.Error("get session failed", "account_id", ident.AccountID, "err", err)
			writeError(w, http.StatusInternalServerError, "storage_error", "failed to load session")
			return
		default:
			expired := existing.Status == memory.SessionStatusExpired ||
				(existing.Status != memory.SessionStatusActive && now.Sub(existing.LastActiveAt) > s.cfg.Session.RetentionWindow)
			if expired {
				if s.cfg.Session.ResumeMismatchPolicy != "create_new" {
					writeError(w, http.StatusGone, "session_expired", "session retention window expired")
					return
				}
			} else {
				roomName := existing.RoomName
				if roomName == "" || !s.dispatcher.HasActiveAgent(existing.ID) {
					roomName = s.newRoomName(existing.ID)
				}
				if err := s.store.UpdateSessionRoom(
					ctx, ident.AccountID, existing.ID, roomName,
					memory.SessionStatusActive, s.cfg.Server.InstanceID, leaseUntil,
				); err != nil {
					s.logger.Error("update resumed session failed", "account_id", ident.AccountID, "session_id", existing.ID, "err", err)
					writeError(w, http.StatusInternalServerError, "storage_error", "failed to resume session")
					return
				}
				existing.RoomName = roomName
				existing.Status = memory.SessionStatusActive
				sess = existing
				resumed = true
			}
		}
	}

	if sess == nil {
		if !s.limiter.Allow(ident.AccountID) {
			writeError(w, http.StatusTooManyRequests, "rate_limited", "session creation rate limit exceeded")
			return
		}
		activeCount, err := s.store.CountActiveSessions(ctx, ident.AccountID)
		if err != nil {
			s.logger.Error("count active sessions failed", "account_id", ident.AccountID, "err", err)
			writeError(w, http.StatusInternalServerError, "storage_error", "failed to check active sessions")
			return
		}
		if activeCount >= s.cfg.Session.MaxConcurrentPerAccount {
			writeError(w, http.StatusConflict, "concurrent_session_limit", "maximum concurrent active sessions reached")
			return
		}

		sessionID := uuid.NewString()
		roomName := s.newRoomName(sessionID)
		created, err := s.store.CreateSession(ctx, memory.Session{
			ID:             sessionID,
			AccountID:      ident.AccountID,
			RoomName:       roomName,
			Status:         memory.SessionStatusActive,
			OwnerInstance:  s.cfg.Server.InstanceID,
			LeaseExpiresAt: &leaseUntil,
		})
		if err != nil {
			s.logger.Error("create session failed", "account_id", ident.AccountID, "err", err)
			writeError(w, http.StatusInternalServerError, "storage_error", "failed to create session")
			return
		}
		sess = created
	}

	if err := s.dispatcher.EnsureAgent(ctx, ident.AccountID, sess.ID, sess.RoomName); err != nil {
		s.logger.Error("dispatch agent failed", "account_id", ident.AccountID, "session_id", sess.ID, "err", err)
		if !resumed {
			_ = s.store.CloseSession(context.Background(), ident.AccountID, sess.ID)
		}
		writeError(w, http.StatusBadGateway, "agent_dispatch_failed", "failed to dispatch room agent")
		return
	}

	lkToken, exp, err := s.minter.MintUserToken(sess.RoomName, ident.AccountID, sess.ID)
	if err != nil {
		s.logger.Error("mint livekit user token failed", "session_id", sess.ID, "err", err)
		writeError(w, http.StatusInternalServerError, "token_error", "failed to issue LiveKit token")
		return
	}

	writeJSON(w, http.StatusOK, sessionResponse{
		SessionID:    sess.ID,
		RoomName:     sess.RoomName,
		LiveKitURL:   s.cfg.LiveKit.URL,
		LiveKitToken: lkToken,
		ExpiresAt:    exp,
		Resumed:      resumed,
	})
}

func (s *Server) handleRenewSessionToken(w http.ResponseWriter, r *http.Request, ident Identity) {
	sessionID := r.PathValue("id")
	if sessionID == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "missing session id")
		return
	}
	ctx := r.Context()
	sess, err := s.store.GetSession(ctx, ident.AccountID, sessionID)
	switch {
	case errors.Is(err, memory.ErrSessionForbidden):
		writeError(w, http.StatusForbidden, "forbidden", "session belongs to another account")
		return
	case errors.Is(err, memory.ErrNotFound):
		writeError(w, http.StatusNotFound, "session_not_found", "session not found")
		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "storage_error", "failed to load session")
		return
	}
	if sess.Status != memory.SessionStatusActive {
		writeError(w, http.StatusGone, "session_closed", "session is no longer active")
		return
	}

	leaseUntil := time.Now().UTC().Add(s.cfg.Session.RetentionWindow)
	if err := s.store.TouchSession(ctx, ident.AccountID, sess.ID, s.cfg.Server.InstanceID, leaseUntil); err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "failed to renew session lease")
		return
	}
	if err := s.dispatcher.EnsureAgent(ctx, ident.AccountID, sess.ID, sess.RoomName); err != nil {
		writeError(w, http.StatusBadGateway, "agent_dispatch_failed", "failed to ensure room agent")
		return
	}

	lkToken, exp, err := s.minter.MintUserToken(sess.RoomName, ident.AccountID, sess.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "token_error", "failed to issue LiveKit token")
		return
	}

	writeJSON(w, http.StatusOK, sessionResponse{
		SessionID:    sess.ID,
		RoomName:     sess.RoomName,
		LiveKitURL:   s.cfg.LiveKit.URL,
		LiveKitToken: lkToken,
		ExpiresAt:    exp,
		Resumed:      true,
	})
}

func (s *Server) handleDeleteSession(w http.ResponseWriter, r *http.Request, ident Identity) {
	sessionID := r.PathValue("id")
	if sessionID == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "missing session id")
		return
	}
	ctx := r.Context()
	if _, err := s.store.GetSession(ctx, ident.AccountID, sessionID); err != nil {
		switch {
		case errors.Is(err, memory.ErrSessionForbidden):
			writeError(w, http.StatusForbidden, "forbidden", "session belongs to another account")
		case errors.Is(err, memory.ErrNotFound):
			writeError(w, http.StatusNotFound, "session_not_found", "session not found")
		default:
			writeError(w, http.StatusInternalServerError, "storage_error", "failed to look up session")
		}
		return
	}

	if s.dispatcher != nil {
		s.dispatcher.Stop(sessionID)
	}
	if err := s.store.CloseSession(ctx, ident.AccountID, sessionID); err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "failed to close session")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":     "closed",
		"session_id": sessionID,
	})
}

func (s *Server) handleDeleteMemory(w http.ResponseWriter, r *http.Request, ident Identity) {
	clearedAt := time.Now().UTC()
	if err := s.store.ClearAccountMemory(r.Context(), ident.AccountID, clearedAt); err != nil {
		s.logger.Error("clear memory failed", "account_id", ident.AccountID, "err", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "failed to clear memory")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":            "cleared",
		"account_id":        ident.AccountID,
		"memory_cleared_at": clearedAt,
	})
}

func (s *Server) newRoomName(sessionID string) string {
	short := uuid.NewString()[:8]
	return s.cfg.LiveKit.RoomPrefix + sessionID + "-" + short
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if h == "" {
		return ""
	}
	const prefix = "Bearer "
	if len(h) > len(prefix) && strings.EqualFold(h[:len(prefix)], prefix) {
		return strings.TrimSpace(h[len(prefix):])
	}
	return ""
}

func decodeOptionalJSON(body io.ReadCloser, dst any) error {
	if body == nil {
		return nil
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, 64<<10))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	return json.Unmarshal(data, dst)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"error":   code,
		"message": msg,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
