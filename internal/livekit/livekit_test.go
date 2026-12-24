package livekit

import (
	"testing"

	"github.com/livekit/protocol/auth"
	lksdk "github.com/livekit/server-sdk-go/v2"
)

func TestEnvelopeRoundTripAndValidation(t *testing.T) {
	env, err := NewEnvelope(EventStateChanged, "sess-1", 3, 7, StateChangedPayload{State: StateSpeaking})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	raw, err := EncodeEnvelope(env)
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}
	decoded, err := DecodeEnvelope(raw)
	if err != nil {
		t.Fatalf("DecodeEnvelope: %v", err)
	}
	if decoded.Type != EventStateChanged || decoded.SessionID != "sess-1" || decoded.TurnID != 3 || decoded.Seq != 7 {
		t.Fatalf("unexpected decoded envelope: %+v", decoded)
	}
	p, err := DecodePayload[StateChangedPayload](decoded)
	if err != nil || p.State != StateSpeaking {
		t.Fatalf("DecodePayload = %+v, err=%v", p, err)
	}

	if _, err := DecodeEnvelope([]byte(`{"type":"unknown.event","session_id":"s"}`)); err == nil {
		t.Fatal("expected error on unknown event type")
	}
	if _, err := DecodeEnvelope([]byte(`{"type":"playback.flush","session_id":"","turn_id":0,"seq":0}`)); err == nil {
		t.Fatal("expected error on empty session_id")
	}
	if _, err := DecodeDataPacket(&lksdk.UserDataPacket{Payload: raw}); err != nil {
		t.Fatalf("DecodeDataPacket: %v", err)
	}
}

func TestTokenMinterAndMetadataVerification(t *testing.T) {
	minter := NewTokenMinter("devkey", "secret-key-for-testing-123456", 0)
	jwtStr, exp, err := minter.MintUserToken("dolores-room-1", "acct-alice", "sess-42")
	if err != nil {
		t.Fatalf("MintUserToken: %v", err)
	}
	if exp.IsZero() {
		t.Fatal("expected non-zero expiry")
	}

	verifier, err := auth.ParseAPIToken(jwtStr)
	if err != nil {
		t.Fatalf("ParseAPIToken: %v", err)
	}
	_, claims, err := verifier.Verify("secret-key-for-testing-123456")
	if err != nil {
		t.Fatalf("Verify JWT: %v", err)
	}
	if claims.Identity != "user:acct-alice" {
		t.Fatalf("Identity = %q, want user:acct-alice", claims.Identity)
	}
	if claims.Video.Room != "dolores-room-1" || !claims.Video.RoomJoin {
		t.Fatalf("unexpected VideoGrant: %+v", claims.Video)
	}
	if claims.Video.CanUpdateOwnMetadata == nil || *claims.Video.CanUpdateOwnMetadata {
		t.Fatalf("expected CanUpdateOwnMetadata=false, got %v", claims.Video.CanUpdateOwnMetadata)
	}

	meta, err := VerifyUserParticipant(claims.Identity, claims.Metadata, "acct-alice", "sess-42")
	if err != nil {
		t.Fatalf("VerifyUserParticipant: %v", err)
	}
	if meta.AccountID != "acct-alice" || meta.SessionID != "sess-42" {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	if _, err := VerifyUserParticipant(claims.Identity, claims.Metadata, "acct-bob", "sess-42"); err == nil {
		t.Fatal("expected mismatch error for wrong account")
	}
}
