# Repository Guidelines

## Project Overview
Dolores is a real-time voice conversation bot built on LiveKit. The project consists of two Go binaries:
- **Client**: macOS-only audio capture/playback and WebRTC connection to LiveKit.
- **Server**: Agent that receives audio, orchestrates STT → LLM → TTS, and returns synthesized audio.

The backend connects to STT/LLM/TTS services through configurable HTTP endpoints. Do not assume OpenAI models or protocols; provider adapters must implement each service's actual HTTP request, response, and streaming format (chunked, SSE, or WebSocket upgrade where the provider requires it). The agent supports multi-turn conversation with session-scoped memory.

## Architecture & Data Flow
```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│   macOS     │  WebRTC  │   LiveKit    │  WebRTC  │   Agent     │
│   Client    │◄────────►│   Server     │◄────────►│   (Go)      │
│   (Go)      │   Audio   │   (SFU)     │   Audio   │             │
└─────────────┘         └──────────────┘         └─────────────┘
                                                        │
                                                        ▼
                                                   ┌─────────
                                                   │  Models   │
                                                   │  (HTTP)   │
                                                   └─────────
```

- **Client** captures microphone audio via CoreAudio, encodes to Opus, publishes to a LiveKit room, and subscribes/plays remote audio.
- **Server** subscribes to the user's audio track, streams it to an STT provider, adds the recognized turn to that conversation's memory, sends the relevant conversation context to an LLM, streams the response to a TTS provider, and publishes synthesized audio back to the room.
- **Conversation memory** uses short-term context plus PostgreSQL-backed long-term memory, both scoped to an authenticated stable account ID. Serialize turns within each session, enforce configurable context/token limits, support reset/expiry/deletion, and never mix users' sessions. Do not persist raw audio by default.

## Key Directories
```
Dolores/
├── cmd/
│   ├── client/                # macOS client entry point
│   └── server/                # API + agent entry point
├── internal/
│   ├── audio/                 # Codec, resampling, VAD, pacing; macOS capture/playback (darwin build tag)
│   ├── livekit/               # Room, track, token, DataChannel adapters
│   ├── api/                   # HTTPS API and authentication
│   ├── conversation/          # Session state machine, turn orchestration, segmentation, barge-in
│   ├── memory/                # Short-term context, summaries, long-term memory interfaces
│   ├── storage/postgres/      # PostgreSQL repositories and migrations
│   ├── provider/stt/          # Speech-to-text adapters
│   ├── provider/llm/          # Language model adapters
│   ├── provider/tts/          # Text-to-speech adapters
│   ├── provider/embedding/    # Embedding adapters (long-term memory retrieval)
│   └── config/                # YAML configuration loading and validation
├── docs/plans/                # Design documents
├── go.mod
└── go.sum
```

## Development Commands
```bash
# Build
go build ./cmd/client
go build ./cmd/server

# Run
go run ./cmd/client
go run ./cmd/server

# Test
go test ./...

# Lint
gofmt -w .
go vet ./...
```

## Code Conventions & Common Patterns
- **Module path**: `github.com/yourname/dolores` (update as needed).
- **Configuration**: YAML files with environment variable expansion for secrets. Model endpoints and credentials, conversation context limits, and memory retention/storage settings should be configurable.
- **Provider abstraction**: Each model type (STT/LLM/TTS) exposes a common interface with provider-specific implementations. Keep endpoint, authentication, model identifier, and provider-specific options configurable; do not bake in OpenAI defaults or wire formats.
- **Error handling**: Wrap provider errors with context; return typed errors for retry/fallback logic.
- **Async patterns**: Use channels for audio streaming; avoid blocking the WebRTC read loop.
- **Dependency injection**: Pass provider clients and config into the agent/server constructors.

## Important Files
- `docs/plans/dolores-design.md`: Validated architecture, conversation memory, provider, and rollout design.
- `cmd/client/main.go`: Client entry point.
- `cmd/server/main.go`: Server entry point.
- `internal/config/config.go`: Configuration struct and loader.
- `internal/audio/capture.go`: CoreAudio capture (VoiceProcessingIO for echo cancellation).
- `internal/audio/player.go`: CoreAudio playback with flushable buffer.
- `internal/conversation/`: Session state machine and turn orchestration.
- `internal/provider/stt/stt.go`: STT interface and provider registry.
- `internal/provider/llm/llm.go`: LLM interface and provider registry.
- `internal/provider/tts/tts.go`: TTS interface and provider registry.

## Runtime/Tooling Preferences
- **Go version**: 1.21+
- **OS**: macOS only for client (CoreAudio dependencies).
- **Package manager**: Go modules.
- **LiveKit SDK**: `github.com/livekit/server-sdk-go/v2`.
- **WebRTC**: `github.com/pion/webrtc/v4` for low-level audio access if needed.

## Testing & QA
- Unit tests for audio codecs, provider clients, and configuration parsing.
- Integration tests using mock HTTP servers for STT/LLM/TTS providers.
- Manual testing on macOS with real microphone/speaker hardware.