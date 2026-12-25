package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	lkauth "github.com/livekit/protocol/auth"

	"github.com/feixiao/Dolores/internal/config"
	"github.com/feixiao/Dolores/internal/livekit"
	"github.com/feixiao/Dolores/internal/memory"
)

type fakeDispatcher struct {
	mu      sync.Mutex
	active  map[string]string
	stopped []string
}

func newFakeDispatcher() *fakeDispatcher {
	return &fakeDispatcher{active: make(map[string]string)}
}

func (f *fakeDispatcher) EnsureAgent(_ context.Context, _, sessionID, roomName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.active[sessionID] = roomName
	return nil
}

func (f *fakeDispatcher) HasActiveAgent(sessionID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.active[sessionID]
	return ok
}

func (f *fakeDispatcher) Stop(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.active, sessionID)
	f.stopped = append(f.stopped, sessionID)
}

func (f *fakeDispatcher) ActiveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.active)
}

type failingPingStore struct {
	memory.Store
}

func (f *failingPingStore) Ping(context.Context) error {
	return errors.New("db down")
}

func testConfig() *config.Config {
	cfg := &config.Config{
		Server: config.ServerConfig{
			ListenAddr: ":0",
			InstanceID: "test-inst-1",
		},
		Auth: config.AuthConfig{
			TokenSigningSecret: "test-signing-secret-at-least-32-bytes!",
			AccessTokenTTL:     10 * time.Minute,
			APIKeys: []config.APIKeyConfig{
				{AccountID: "acct-alice", Key: "key-alice"},
				{AccountID: "acct-bob", Key: "key-bob"},
			},
		},
		LiveKit: config.LiveKitConfig{
			URL:        "ws://127.0.0.1:7880",
			APIKey:     "devkey",
			APISecret:  "secret-for-livekit-testing-12345",
			TokenTTL:   10 * time.Minute,
			RoomPrefix: "dolores-",
		},
		Postgres: config.PostgresConfig{Mode: "memory"},
		Session: config.SessionConfig{
			RetentionWindow:         5 * time.Minute,
			IdleTimeout:             5 * time.Minute,
			MaxConcurrentPerAccount: 1,
			CreateRateLimitPerMin:   100,
			CreateRateLimitBurst:    10,
			ResumeMismatchPolicy:    "reject",
			EchoMode:                true,
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func newTestServer(t *testing.T, store memory.Store, cfg *config.Config) (*httptest.Server, *fakeDispatcher) {
	t.Helper()
	auth, err := NewHMACAuthenticator(cfg.Auth.TokenSigningSecret, cfg.Auth.AccessTokenTTL, cfg.Auth.APIKeys)
	if err != nil {
		t.Fatalf("NewHMACAuthenticator: %v", err)
	}
	minter := livekit.NewTokenMinter(cfg.LiveKit.APIKey, cfg.LiveKit.APISecret, cfg.LiveKit.TokenTTL)
	disp := newFakeDispatcher()
	srv := NewServer(cfg, store, auth, minter, disp, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, disp
}

func exchangeKey(t *testing.T, baseURL, apiKey string) (int, AccessToken) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"api_key": apiKey})
	resp, err := http.Post(baseURL+"/auth/token", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /auth/token: %v", err)
	}
	defer resp.Body.Close()
	var tok AccessToken
	_ = json.NewDecoder(resp.Body).Decode(&tok)
	return resp.StatusCode, tok
}

func doAuthed(t *testing.T, method, url, token string, payload any) (*http.Response, []byte) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		b, _ := json.Marshal(payload)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func TestAPIAuthSessionIsolationAndMemoryClear(t *testing.T) {
	store := memory.NewMemStore()
	cfg := testConfig()
	ts, disp := newTestServer(t, store, cfg)

	// 1. Healthz ok
	resp, _ := doAuthed(t, http.MethodGet, ts.URL+"/healthz", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", resp.StatusCode)
	}

	// 2. Unauthenticated request rejected
	resp, _ = doAuthed(t, http.MethodPost, ts.URL+"/sessions", "", nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("POST /sessions without token = %d, want 401", resp.StatusCode)
	}

	// 3. Invalid API key rejected
	status, _ := exchangeKey(t, ts.URL, "wrong-key")
	if status != http.StatusUnauthorized {
		t.Fatalf("POST /auth/token wrong key = %d, want 401", status)
	}

	// 4. Alice and Bob exchange keys for short-lived tokens
	status, aliceTok := exchangeKey(t, ts.URL, "key-alice")
	if status != http.StatusOK || aliceTok.AccountID != "acct-alice" {
		t.Fatalf("alice auth failed: status=%d tok=%+v", status, aliceTok)
	}
	status, bobTok := exchangeKey(t, ts.URL, "key-bob")
	if status != http.StatusOK || bobTok.AccountID != "acct-bob" {
		t.Fatalf("bob auth failed: status=%d tok=%+v", status, bobTok)
	}

	// 5. Alice creates a session
	resp, raw := doAuthed(t, http.MethodPost, ts.URL+"/sessions", aliceTok.Token, map[string]string{})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice POST /sessions = %d: %s", resp.StatusCode, string(raw))
	}
	var aliceSess sessionResponse
	if err := json.Unmarshal(raw, &aliceSess); err != nil {
		t.Fatalf("unmarshal session: %v", err)
	}
	if aliceSess.SessionID == "" || aliceSess.RoomName == "" || aliceSess.LiveKitToken == "" || aliceSess.Resumed {
		t.Fatalf("unexpected aliceSess: %+v", aliceSess)
	}
	if !disp.HasActiveAgent(aliceSess.SessionID) {
		t.Fatal("expected agent dispatched for alice session")
	}

	// Verify signed LiveKit JWT claims & metadata
	verifier, err := lkauth.ParseAPIToken(aliceSess.LiveKitToken)
	if err != nil {
		t.Fatalf("ParseAPIToken: %v", err)
	}
	_, claims, err := verifier.Verify(cfg.LiveKit.APISecret)
	if err != nil {
		t.Fatalf("Verify LiveKit JWT: %v", err)
	}
	if _, err := livekit.VerifyUserParticipant(claims.Identity, claims.Metadata, "acct-alice", aliceSess.SessionID); err != nil {
		t.Fatalf("VerifyUserParticipant: %v", err)
	}

	// 6. Concurrent session limit enforced (max 1)
	resp, _ = doAuthed(t, http.MethodPost, ts.URL+"/sessions", aliceTok.Token, map[string]string{})
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("second concurrent session = %d, want 409", resp.StatusCode)
	}

	// 7. Account isolation: Bob cannot resume, renew token, or delete Alice's session
	resp, _ = doAuthed(t, http.MethodPost, ts.URL+"/sessions", bobTok.Token, map[string]string{"session_id": aliceSess.SessionID})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("bob resume alice session = %d, want 403", resp.StatusCode)
	}
	resp, _ = doAuthed(t, http.MethodPost, ts.URL+"/sessions/"+aliceSess.SessionID+"/token", bobTok.Token, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("bob renew alice token = %d, want 403", resp.StatusCode)
	}
	resp, _ = doAuthed(t, http.MethodDelete, ts.URL+"/sessions/"+aliceSess.SessionID, bobTok.Token, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("bob delete alice session = %d, want 403", resp.StatusCode)
	}

	// 8. Alice renews her LiveKit token
	resp, raw = doAuthed(t, http.MethodPost, ts.URL+"/sessions/"+aliceSess.SessionID+"/token", aliceTok.Token, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice renew token = %d: %s", resp.StatusCode, string(raw))
	}

	// 9. Alice closes session -> agent stopped -> Alice can resume within retention window
	resp, _ = doAuthed(t, http.MethodDelete, ts.URL+"/sessions/"+aliceSess.SessionID, aliceTok.Token, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice DELETE /sessions = %d", resp.StatusCode)
	}
	if disp.HasActiveAgent(aliceSess.SessionID) {
		t.Fatal("expected agent stopped on DELETE /sessions")
	}

	resp, raw = doAuthed(t, http.MethodPost, ts.URL+"/sessions", aliceTok.Token, map[string]string{"session_id": aliceSess.SessionID})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice resume session = %d: %s", resp.StatusCode, string(raw))
	}
	var resumedSess sessionResponse
	_ = json.Unmarshal(raw, &resumedSess)
	if !resumedSess.Resumed {
		t.Fatal("expected Resumed=true")
	}

	// 10. DELETE /memory sets memory_cleared_at for Alice only
	resp, _ = doAuthed(t, http.MethodDelete, ts.URL+"/memory", aliceTok.Token, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /memory = %d", resp.StatusCode)
	}
	acc, err := store.EnsureAccount(context.Background(), "acct-alice")
	if err != nil || acc.MemoryClearedAt.Year() < 2020 {
		t.Fatalf("expected updated MemoryClearedAt, got %+v err=%v", acc, err)
	}
}

func TestRateLimitingAndDegradedHealthz(t *testing.T) {
	cfg := testConfig()
	cfg.Session.MaxConcurrentPerAccount = 10
	cfg.Session.CreateRateLimitPerMin = 1
	cfg.Session.CreateRateLimitBurst = 1

	store := memory.NewMemStore()
	ts, _ := newTestServer(t, store, cfg)
	_, aliceTok := exchangeKey(t, ts.URL, "key-alice")

	resp, _ := doAuthed(t, http.MethodPost, ts.URL+"/sessions", aliceTok.Token, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first create = %d, want 200", resp.StatusCode)
	}
	resp, _ = doAuthed(t, http.MethodPost, ts.URL+"/sessions", aliceTok.Token, nil)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("rate-limited create = %d, want 429", resp.StatusCode)
	}

	// Degraded healthz
	badTS, _ := newTestServer(t, &failingPingStore{Store: store}, cfg)
	resp, _ = doAuthed(t, http.MethodGet, badTS.URL+"/healthz", "", nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("degraded /healthz = %d, want 503", resp.StatusCode)
	}

	// Metrics endpoint returns Prometheus text and JSON
	resp, raw := doAuthed(t, http.MethodGet, ts.URL+"/metrics", "", nil)
	if resp.StatusCode != http.StatusOK || !bytes.Contains(raw, []byte("dolores_active_sessions")) {
		t.Fatalf("GET /metrics = %d body=%s", resp.StatusCode, string(raw))
	}
	resp, raw = doAuthed(t, http.MethodGet, ts.URL+"/metrics?format=json", "", nil)
	if resp.StatusCode != http.StatusOK || !bytes.Contains(raw, []byte(`"active_sessions"`)) {
		t.Fatalf("GET /metrics?format=json = %d body=%s", resp.StatusCode, string(raw))
	}
}
