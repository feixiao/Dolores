package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseAndEnvExpansion(t *testing.T) {
	t.Setenv("DOLORES_AUTH_SECRET", "super-secret-signing-key-123456")
	t.Setenv("DOLORES_USER_KEY", "dlk_test_key_alice")
	t.Setenv("LK_SECRET", "secret")
	t.Setenv("PG_DSN", "postgres://dolores:dolores@localhost:5432/dolores?sslmode=disable")

	yml := `
server:
  listen_addr: "${LISTEN_ADDR:-127.0.0.1:8080}"
auth:
  token_signing_secret: "${DOLORES_AUTH_SECRET}"
  access_token_ttl: 20m
  api_keys:
    - account_id: "acct-alice"
      key: "$DOLORES_USER_KEY"
livekit:
  url: "ws://127.0.0.1:7880"
  api_key: "devkey"
  api_secret: "${LK_SECRET}"
postgres:
  dsn: "${PG_DSN}"
session:
  echo_mode: true
providers:
  stt:
    kind: "deepgram"
    endpoint: "wss://api.example.com/v1/listen"
    transport: "websocket"
`
	cfg, err := Parse([]byte(yml))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if cfg.Server.ListenAddr != "127.0.0.1:8080" {
		t.Fatalf("ListenAddr = %q, want 127.0.0.1:8080", cfg.Server.ListenAddr)
	}
	if cfg.Auth.AccessTokenTTL != 20*time.Minute {
		t.Fatalf("AccessTokenTTL = %v, want 20m", cfg.Auth.AccessTokenTTL)
	}
	if cfg.Auth.APIKeys[0].Key != "dlk_test_key_alice" {
		t.Fatalf("APIKeys[0].Key = %q", cfg.Auth.APIKeys[0].Key)
	}
	if cfg.LiveKit.TokenTTL != 10*time.Minute {
		t.Fatalf("default LiveKit.TokenTTL = %v, want 10m", cfg.LiveKit.TokenTTL)
	}
	if cfg.Session.MaxConcurrentPerAccount != 1 {
		t.Fatalf("MaxConcurrentPerAccount = %d, want 1", cfg.Session.MaxConcurrentPerAccount)
	}
	if cfg.Providers.STT == nil || cfg.Providers.STT.FirstByteTimeout != 5*time.Second {
		t.Fatalf("Provider defaults not applied: %+v", cfg.Providers.STT)
	}
}

func TestValidateRejectsInvalidConfig(t *testing.T) {
	yml := `
server:
  tls_cert_file: "/tmp/cert.pem"
auth:
  token_signing_secret: "short"
livekit:
  url: "ftp://bad"
postgres:
  mode: "postgres"
  dsn: ""
memory:
  summary_high_watermark: 0.4
  summary_low_watermark: 0.5
`
	_, err := Parse([]byte(yml))
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}
	for _, want := range []string{
		"tls_cert_file",
		"token_signing_secret",
		"api_keys",
		"livekit.url",
		"postgres.dsn",
		"watermarks",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing expected substring %q", err.Error(), want)
		}
	}
}
