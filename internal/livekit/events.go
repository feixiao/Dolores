package livekit

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type EventType string

const (
	EventStateChanged   EventType = "state.changed"
	EventTranscriptUser EventType = "transcript.user"
	EventAssistantText  EventType = "assistant.text"
	EventPlaybackFlush  EventType = "playback.flush"
	EventError          EventType = "error"
	EventSessionReset   EventType = "session.reset"
	EventResponseCancel EventType = "response.cancel"
)

const (
	StateListening = "listening"
	StateThinking  = "thinking"
	StateSpeaking  = "speaking"
	StateError     = "error"
)

// Envelope is the uniform JSON message carried over LiveKit reliable DataChannel.
type Envelope struct {
	Type      EventType       `json:"type"`
	SessionID string          `json:"session_id"`
	TurnID    int             `json:"turn_id"`
	Seq       int             `json:"seq"`
	SentAtMs  int64           `json:"ts_ms,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

type StateChangedPayload struct {
	State string `json:"state"`
}

type TranscriptUserPayload struct {
	Text  string `json:"text"`
	Final bool   `json:"final"`
}

type AssistantTextPayload struct {
	Text  string `json:"text"`
	Final bool   `json:"final"`
}

type PlaybackFlushPayload struct {
	Reason string `json:"reason,omitempty"`
}

type ErrorPayload struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

type SessionResetPayload struct{}

type ResponseCancelPayload struct {
	Reason string `json:"reason,omitempty"`
}

func IsValidEventType(t EventType) bool {
	switch t {
	case EventStateChanged,
		EventTranscriptUser,
		EventAssistantText,
		EventPlaybackFlush,
		EventError,
		EventSessionReset,
		EventResponseCancel:
		return true
	default:
		return false
	}
}

func NewEnvelope(typ EventType, sessionID string, turnID, seq int, payload any) (Envelope, error) {
	if !IsValidEventType(typ) {
		return Envelope{}, fmt.Errorf("unknown event type %q", typ)
	}
	if sessionID == "" {
		return Envelope{}, errors.New("session_id is required")
	}
	if turnID < 0 || seq < 0 {
		return Envelope{}, errors.New("turn_id and seq must be non-negative")
	}
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return Envelope{}, fmt.Errorf("marshal payload: %w", err)
		}
		raw = b
	}
	return Envelope{
		Type:      typ,
		SessionID: sessionID,
		TurnID:    turnID,
		Seq:       seq,
		SentAtMs:  time.Now().UnixMilli(),
		Payload:   raw,
	}, nil
}

func EncodeEnvelope(env Envelope) ([]byte, error) {
	if err := ValidateEnvelope(env); err != nil {
		return nil, err
	}
	return json.Marshal(env)
}

func DecodeEnvelope(data []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return Envelope{}, fmt.Errorf("decode envelope: %w", err)
	}
	if err := ValidateEnvelope(env); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

func ValidateEnvelope(env Envelope) error {
	if !IsValidEventType(env.Type) {
		return fmt.Errorf("invalid event type %q", env.Type)
	}
	if env.SessionID == "" {
		return errors.New("missing session_id in envelope")
	}
	if env.TurnID < 0 || env.Seq < 0 {
		return errors.New("negative turn_id or seq in envelope")
	}
	return nil
}

func DecodePayload[T any](env Envelope) (T, error) {
	var out T
	if len(env.Payload) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(env.Payload, &out); err != nil {
		return out, fmt.Errorf("decode %s payload: %w", env.Type, err)
	}
	return out, nil
}
