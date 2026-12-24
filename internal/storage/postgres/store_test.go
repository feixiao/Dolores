package postgres

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/yourname/dolores/internal/memory"
)

func TestMigrationsEmbedded(t *testing.T) {
	entries, err := migrationsFS.ReadDir("migrations")
	if err != nil {
		t.Fatalf("ReadDir migrations: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("expected embedded migrations")
	}
	sqlBytes, err := migrationsFS.ReadFile("migrations/00001_init.sql")
	if err != nil {
		t.Fatalf("read 00001_init.sql: %v", err)
	}
	content := string(sqlBytes)
	for _, want := range []string{
		"CREATE EXTENSION IF NOT EXISTS vector",
		"CREATE TABLE IF NOT EXISTS accounts",
		"CREATE TABLE IF NOT EXISTS sessions",
		"CREATE TABLE IF NOT EXISTS turns",
		"UNIQUE (session_id, turn_seq, role)",
		"CREATE TABLE IF NOT EXISTS session_summaries",
		"CREATE TABLE IF NOT EXISTS memory_facts",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("migration missing %q", want)
		}
	}
}

func TestPostgresStoreIntegration(t *testing.T) {
	dsn := os.Getenv("DOLORES_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("DOLORES_TEST_PG_DSN not set; skipping real PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := NewStore(ctx, dsn, 4, 1, true)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	alice := "acct-test-" + uuid.NewString()
	bob := "acct-test-" + uuid.NewString()
	sessID := uuid.NewString()

	if _, err := store.CreateSession(ctx, memory.Session{
		ID:            sessID,
		AccountID:     alice,
		RoomName:      "room-" + sessID,
		Status:        memory.SessionStatusActive,
		OwnerInstance: "test-1",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() {
		_ = store.DeleteSession(context.Background(), alice, sessID)
	}()

	// Account isolation: bob cannot read or delete alice's session.
	if _, err := store.GetSession(ctx, bob, sessID); err != memory.ErrSessionForbidden {
		t.Fatalf("GetSession(bob) = %v, want ErrSessionForbidden", err)
	}
	if err := store.DeleteSession(ctx, bob, sessID); err != memory.ErrSessionForbidden {
		t.Fatalf("DeleteSession(bob) = %v, want ErrSessionForbidden", err)
	}

	// Idempotent turn append via (session_id, turn_seq, role).
	turn := memory.Turn{
		SessionID: sessID,
		AccountID: alice,
		TurnSeq:   1,
		Role:      "user",
		Text:      "hello",
		Status:    memory.TurnStatusComplete,
	}
	if err := store.AppendTurn(ctx, turn); err != nil {
		t.Fatalf("AppendTurn 1: %v", err)
	}
	if err := store.AppendTurn(ctx, turn); err != nil {
		t.Fatalf("AppendTurn duplicate: %v", err)
	}
	turns, err := store.ListTurns(ctx, alice, sessID)
	if err != nil || len(turns) != 1 {
		t.Fatalf("ListTurns = %d, err=%v", len(turns), err)
	}

	if err := store.ClearAccountMemory(ctx, alice, time.Now().UTC()); err != nil {
		t.Fatalf("ClearAccountMemory: %v", err)
	}
}
