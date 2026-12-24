package livekit

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/livekit/protocol/auth"
)

// ParticipantMetadata is embedded into LiveKit participant metadata signed by the server.
type ParticipantMetadata struct {
	AccountID string `json:"account_id"`
	SessionID string `json:"session_id"`
	Role      string `json:"role"`
}

// TokenMinter issues short-lived LiveKit access tokens with minimal permissions.
type TokenMinter struct {
	apiKey    string
	apiSecret string
	ttl       time.Duration
}

func NewTokenMinter(apiKey, apiSecret string, ttl time.Duration) *TokenMinter {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return &TokenMinter{
		apiKey:    apiKey,
		apiSecret: apiSecret,
		ttl:       ttl,
	}
}

func UserIdentity(accountID string) string {
	return "user:" + accountID
}

func AgentIdentity(sessionID string) string {
	return "agent:" + sessionID
}

// MintUserToken issues a short-lived LiveKit JWT for an authenticated user.
// The user's identity is set to user:<account_id>, metadata is signed server-side,
// and CanUpdateOwnMetadata is explicitly disabled.
func (m *TokenMinter) MintUserToken(roomName, accountID, sessionID string) (string, time.Time, error) {
	if roomName == "" || accountID == "" || sessionID == "" {
		return "", time.Time{}, errors.New("roomName, accountID, and sessionID are required")
	}
	meta := ParticipantMetadata{
		AccountID: accountID,
		SessionID: sessionID,
		Role:      "user",
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("marshal participant metadata: %w", err)
	}
	t := true
	f := false
	grant := &auth.VideoGrant{
		RoomJoin:             true,
		Room:                 roomName,
		CanSubscribe:         &t,
		CanPublishData:       &t,
		CanPublishSources:    []string{"microphone"},
		CanUpdateOwnMetadata: &f,
	}
	expiresAt := time.Now().UTC().Add(m.ttl)
	at := auth.NewAccessToken(m.apiKey, m.apiSecret).
		SetIdentity(UserIdentity(accountID)).
		SetMetadata(string(metaBytes)).
		SetValidFor(m.ttl).
		AddGrant(grant)
	jwt, err := at.ToJWT()
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign livekit user token: %w", err)
	}
	return jwt, expiresAt, nil
}

// MintAgentToken issues a LiveKit JWT for the in-process Agent worker.
func (m *TokenMinter) MintAgentToken(roomName, accountID, sessionID string) (string, time.Time, error) {
	if roomName == "" || accountID == "" || sessionID == "" {
		return "", time.Time{}, errors.New("roomName, accountID, and sessionID are required")
	}
	meta := ParticipantMetadata{
		AccountID: accountID,
		SessionID: sessionID,
		Role:      "agent",
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("marshal agent metadata: %w", err)
	}
	t := true
	f := false
	grant := &auth.VideoGrant{
		RoomJoin:             true,
		Room:                 roomName,
		CanPublish:           &t,
		CanSubscribe:         &t,
		CanPublishData:       &t,
		CanUpdateOwnMetadata: &f,
	}
	expiresAt := time.Now().UTC().Add(m.ttl)
	at := auth.NewAccessToken(m.apiKey, m.apiSecret).
		SetIdentity(AgentIdentity(sessionID)).
		SetMetadata(string(metaBytes)).
		SetValidFor(m.ttl).
		AddGrant(grant)
	jwt, err := at.ToJWT()
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign livekit agent token: %w", err)
	}
	return jwt, expiresAt, nil
}

// VerifyUserParticipant validates that a remote participant's identity and signed metadata
// match the expected account_id and session_id.
func VerifyUserParticipant(identity, rawMeta, expectedAccountID, expectedSessionID string) (ParticipantMetadata, error) {
	var meta ParticipantMetadata
	if identity != UserIdentity(expectedAccountID) {
		return meta, fmt.Errorf("unexpected participant identity %q", identity)
	}
	if err := json.Unmarshal([]byte(rawMeta), &meta); err != nil {
		return meta, fmt.Errorf("invalid participant metadata: %w", err)
	}
	if meta.AccountID != expectedAccountID || meta.SessionID != expectedSessionID || meta.Role != "user" {
		return meta, fmt.Errorf("participant metadata mismatch: account=%q session=%q role=%q", meta.AccountID, meta.SessionID, meta.Role)
	}
	return meta, nil
}
