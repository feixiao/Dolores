package memory

import (
	"context"
	"testing"
	"time"
)

func TestMemStoreIsolationAndIdempotency(t *testing.T) {
	ctx := context.Background()
	s := NewMemStore()

	if _, err := s.CreateSession(ctx, Session{ID: "s1", AccountID: "alice", RoomName: "r1"}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := s.GetSession(ctx, "bob", "s1"); err != ErrSessionForbidden {
		t.Fatalf("GetSession(bob) = %v, want ErrSessionForbidden", err)
	}
	if err := s.DeleteSession(ctx, "bob", "s1"); err != ErrSessionForbidden {
		t.Fatalf("DeleteSession(bob) = %v, want ErrSessionForbidden", err)
	}

	turn := Turn{SessionID: "s1", AccountID: "alice", TurnSeq: 1, Role: "user", Text: "hi", Status: TurnStatusComplete}
	if err := s.AppendTurn(ctx, turn); err != nil {
		t.Fatalf("AppendTurn 1: %v", err)
	}
	if err := s.AppendTurn(ctx, turn); err != nil {
		t.Fatalf("AppendTurn duplicate: %v", err)
	}
	turns, err := s.ListTurns(ctx, "alice", "s1")
	if err != nil || len(turns) != 1 {
		t.Fatalf("ListTurns = %d, err=%v", len(turns), err)
	}

	if err := s.ClearAccountMemory(ctx, "alice", time.Now().UTC()); err != nil {
		t.Fatalf("ClearAccountMemory: %v", err)
	}
}
