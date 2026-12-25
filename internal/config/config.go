package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds the full Dolores server configuration loaded from YAML with env expansion.
type Config struct {
	Server     ServerConfig     `yaml:"server"`
	Auth       AuthConfig       `yaml:"auth"`
	LiveKit    LiveKitConfig    `yaml:"livekit"`
	Postgres   PostgresConfig   `yaml:"postgres"`
	Session    SessionConfig    `yaml:"session"`
	Audio      AudioConfig      `yaml:"audio"`
	Memory     MemoryConfig     `yaml:"memory"`
	Guardrails GuardrailsConfig `yaml:"guardrails"`
	Providers  ProvidersConfig  `yaml:"providers"`
}

type ServerConfig struct {
	ListenAddr      string        `yaml:"listen_addr"`
	TLSCertFile     string        `yaml:"tls_cert_file"`
	TLSKeyFile      string        `yaml:"tls_key_file"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	InstanceID      string        `yaml:"instance_id"`
}

type AuthConfig struct {
	TokenSigningSecret string         `yaml:"token_signing_secret"`
	AccessTokenTTL     time.Duration  `yaml:"access_token_ttl"`
	APIKeys            []APIKeyConfig `yaml:"api_keys"`
}

type APIKeyConfig struct {
	AccountID string `yaml:"account_id"`
	Key       string `yaml:"key"`
}

type LiveKitConfig struct {
	URL        string        `yaml:"url"`
	APIKey     string        `yaml:"api_key"`
	APISecret  string        `yaml:"api_secret"`
	TokenTTL   time.Duration `yaml:"token_ttl"`
	RoomPrefix string        `yaml:"room_prefix"`
}

type PostgresConfig struct {
	Mode           string        `yaml:"mode"` // "postgres" (default) or "memory" (dev/test)
	DSN            string        `yaml:"dsn"`
	MaxConns       int32         `yaml:"max_conns"`
	MinConns       int32         `yaml:"min_conns"`
	ConnectTimeout time.Duration `yaml:"connect_timeout"`
	AutoMigrate    *bool         `yaml:"auto_migrate"`
}

type SessionConfig struct {
	RetentionWindow         time.Duration `yaml:"retention_window"`
	IdleTimeout             time.Duration `yaml:"idle_timeout"`
	MaxConcurrentPerAccount int           `yaml:"max_concurrent_per_account"`
	CreateRateLimitPerMin   int           `yaml:"create_rate_limit_per_min"`
	CreateRateLimitBurst    int           `yaml:"create_rate_limit_burst"`
	ResumeMismatchPolicy    string        `yaml:"resume_mismatch_policy"` // "reject" or "create_new"
	EchoMode                bool          `yaml:"echo_mode"`
}

type AudioConfig struct {
	SampleRate           int           `yaml:"sample_rate"`
	Channels             int           `yaml:"channels"`
	FrameDuration        time.Duration `yaml:"frame_duration"`
	VADSilenceThreshold  time.Duration `yaml:"vad_silence_threshold"`
	BargeInDuration      time.Duration `yaml:"barge_in_duration"`
	MaxUtteranceDuration time.Duration `yaml:"max_utterance_duration"`
}

type MemoryConfig struct {
	ShortTermTokenBudget  int     `yaml:"short_term_token_budget"`
	SummaryHighWatermark  float64 `yaml:"summary_high_watermark"`
	SummaryLowWatermark   float64 `yaml:"summary_low_watermark"`
	LongTermTopK          int     `yaml:"long_term_top_k"`
	LongTermMinSimilarity float64 `yaml:"long_term_min_similarity"`
	SaveFullTranscripts   *bool   `yaml:"save_full_transcripts"`
}

type GuardrailsConfig struct {
	MaxLLMTokens                 int `yaml:"max_llm_tokens"`
	MaxTTSChars                  int `yaml:"max_tts_chars"`
	MaxProviderConcurrencyPerSes int `yaml:"max_provider_concurrency_per_session"`
}

type ProvidersConfig struct {
	STT        *ProviderConfig `yaml:"stt"`
	LLM        *ProviderConfig `yaml:"llm"`
	SummaryLLM *ProviderConfig `yaml:"summary_llm"`
	TTS        *ProviderConfig `yaml:"tts"`
	Embedding  *ProviderConfig `yaml:"embedding"`
}

type ProviderConfig struct {
	Kind             string         `yaml:"kind"`
	Endpoint         string         `yaml:"endpoint"`
	APIKey           string         `yaml:"api_key"`
	Model            string         `yaml:"model"`
	Voice            string         `yaml:"voice"`
	Language         string         `yaml:"language"`
	Transport        string         `yaml:"transport"` // "http", "sse", "chunked", "websocket"
	AudioFormat      string         `yaml:"audio_format"`
	SampleRate       int            `yaml:"sample_rate"`
	ConnectTimeout   time.Duration  `yaml:"connect_timeout"`
	FirstByteTimeout time.Duration  `yaml:"first_byte_timeout"`
	RequestTimeout   time.Duration  `yaml:"request_timeout"`
	MaxResponseBytes int64          `yaml:"max_response_bytes"`
	Extra            map[string]any `yaml:"extra"`
}

// Load reads YAML from path, expands environment variables, applies defaults, and validates.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(raw)
}

// Parse expands environment variables on YAML bytes, unmarshals, applies defaults, and validates.
func Parse(raw []byte) (*Config, error) {
	expanded := expandEnvWithDefaults(string(raw))
	var cfg Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}
	return &cfg, nil
}

var envBracePattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

func expandEnvWithDefaults(input string) string {
	// First handle ${VAR} and ${VAR:-default}.
	out := envBracePattern.ReplaceAllStringFunc(input, func(match string) string {
		sub := envBracePattern.FindStringSubmatch(match)
		name := sub[1]
		if val, ok := os.LookupEnv(name); ok && val != "" {
			return val
		}
		if len(sub) > 2 {
			return sub[2]
		}
		return ""
	})
	// Then expand bare $VAR references (avoiding double-expanding escaped $$ if not used).
	return os.Expand(out, func(key string) string {
		return os.Getenv(key)
	})
}

func (c *Config) ApplyDefaults() {
	if c.Server.ListenAddr == "" {
		c.Server.ListenAddr = ":8080"
	}
	if c.Server.ShutdownTimeout <= 0 {
		c.Server.ShutdownTimeout = 15 * time.Second
	}
	if c.Server.InstanceID == "" {
		if host, err := os.Hostname(); err == nil && host != "" {
			c.Server.InstanceID = host
		} else {
			c.Server.InstanceID = "dolores-1"
		}
	}

	if c.Auth.AccessTokenTTL <= 0 {
		c.Auth.AccessTokenTTL = 15 * time.Minute
	}

	if c.LiveKit.TokenTTL <= 0 {
		c.LiveKit.TokenTTL = 10 * time.Minute
	}
	if c.LiveKit.RoomPrefix == "" {
		c.LiveKit.RoomPrefix = "dolores-"
	}

	if c.Postgres.Mode == "" {
		c.Postgres.Mode = "postgres"
	}
	if c.Postgres.MaxConns <= 0 {
		c.Postgres.MaxConns = 10
	}
	if c.Postgres.MinConns <= 0 {
		c.Postgres.MinConns = 1
	}
	if c.Postgres.ConnectTimeout <= 0 {
		c.Postgres.ConnectTimeout = 5 * time.Second
	}
	if c.Postgres.AutoMigrate == nil {
		t := true
		c.Postgres.AutoMigrate = &t
	}

	if c.Session.RetentionWindow <= 0 {
		c.Session.RetentionWindow = 10 * time.Minute
	}
	if c.Session.IdleTimeout <= 0 {
		c.Session.IdleTimeout = 5 * time.Minute
	}
	if c.Session.MaxConcurrentPerAccount <= 0 {
		c.Session.MaxConcurrentPerAccount = 1
	}
	if c.Session.CreateRateLimitPerMin <= 0 {
		c.Session.CreateRateLimitPerMin = 10
	}
	if c.Session.CreateRateLimitBurst <= 0 {
		c.Session.CreateRateLimitBurst = 5
	}
	if c.Session.ResumeMismatchPolicy == "" {
		c.Session.ResumeMismatchPolicy = "reject"
	}

	if c.Audio.SampleRate <= 0 {
		c.Audio.SampleRate = 48000
	}
	if c.Audio.Channels <= 0 {
		c.Audio.Channels = 1
	}
	if c.Audio.FrameDuration <= 0 {
		c.Audio.FrameDuration = 20 * time.Millisecond
	}
	if c.Audio.VADSilenceThreshold <= 0 {
		c.Audio.VADSilenceThreshold = 500 * time.Millisecond
	}
	if c.Audio.BargeInDuration <= 0 {
		c.Audio.BargeInDuration = 300 * time.Millisecond
	}
	if c.Audio.MaxUtteranceDuration <= 0 {
		c.Audio.MaxUtteranceDuration = 60 * time.Second
	}

	if c.Memory.ShortTermTokenBudget <= 0 {
		c.Memory.ShortTermTokenBudget = 4096
	}
	if c.Memory.SummaryHighWatermark <= 0 {
		c.Memory.SummaryHighWatermark = 0.80
	}
	if c.Memory.SummaryLowWatermark <= 0 {
		c.Memory.SummaryLowWatermark = 0.50
	}
	if c.Memory.LongTermTopK <= 0 {
		c.Memory.LongTermTopK = 5
	}
	if c.Memory.LongTermMinSimilarity <= 0 {
		c.Memory.LongTermMinSimilarity = 0.70
	}
	if c.Memory.SaveFullTranscripts == nil {
		t := true
		c.Memory.SaveFullTranscripts = &t
	}

	if c.Guardrails.MaxLLMTokens <= 0 {
		c.Guardrails.MaxLLMTokens = 1024
	}
	if c.Guardrails.MaxTTSChars <= 0 {
		c.Guardrails.MaxTTSChars = 2000
	}
	if c.Guardrails.MaxProviderConcurrencyPerSes <= 0 {
		c.Guardrails.MaxProviderConcurrencyPerSes = 3
	}

	for _, p := range []*ProviderConfig{
		c.Providers.STT,
		c.Providers.LLM,
		c.Providers.SummaryLLM,
		c.Providers.TTS,
		c.Providers.Embedding,
	} {
		if p != nil {
			p.applyDefaults()
		}
	}
}

func (p *ProviderConfig) applyDefaults() {
	if p.ConnectTimeout <= 0 {
		p.ConnectTimeout = 3 * time.Second
	}
	if p.FirstByteTimeout <= 0 {
		p.FirstByteTimeout = 5 * time.Second
	}
	if p.RequestTimeout <= 0 {
		p.RequestTimeout = 30 * time.Second
	}
	if p.MaxResponseBytes <= 0 {
		p.MaxResponseBytes = 16 << 20 // 16 MiB
	}
}

func (c *Config) Validate() error {
	var errs []error

	if (c.Server.TLSCertFile == "") != (c.Server.TLSKeyFile == "") {
		errs = append(errs, errors.New("server.tls_cert_file and server.tls_key_file must both be set or both empty"))
	}

	if len(c.Auth.TokenSigningSecret) < 16 {
		errs = append(errs, errors.New("auth.token_signing_secret must be at least 16 characters"))
	}
	if len(c.Auth.APIKeys) == 0 {
		errs = append(errs, errors.New("auth.api_keys must contain at least one entry"))
	}
	seenKeys := make(map[string]struct{}, len(c.Auth.APIKeys))
	for i, k := range c.Auth.APIKeys {
		if strings.TrimSpace(k.AccountID) == "" {
			errs = append(errs, fmt.Errorf("auth.api_keys[%d].account_id is required", i))
		}
		if strings.TrimSpace(k.Key) == "" {
			errs = append(errs, fmt.Errorf("auth.api_keys[%d].key is required", i))
		}
		if _, dup := seenKeys[k.Key]; dup {
			errs = append(errs, fmt.Errorf("auth.api_keys[%d].key is duplicated", i))
		}
		seenKeys[k.Key] = struct{}{}
	}

	if c.LiveKit.URL == "" {
		errs = append(errs, errors.New("livekit.url is required"))
	} else if u, err := url.Parse(c.LiveKit.URL); err != nil || (u.Scheme != "ws" && u.Scheme != "wss" && u.Scheme != "http" && u.Scheme != "https") {
		errs = append(errs, fmt.Errorf("livekit.url %q must be a ws/wss/http/https URL", c.LiveKit.URL))
	}
	if c.LiveKit.APIKey == "" {
		errs = append(errs, errors.New("livekit.api_key is required"))
	}
	if c.LiveKit.APISecret == "" {
		errs = append(errs, errors.New("livekit.api_secret is required"))
	}

	switch c.Postgres.Mode {
	case "postgres":
		if strings.TrimSpace(c.Postgres.DSN) == "" {
			errs = append(errs, errors.New("postgres.dsn is required when postgres.mode is \"postgres\""))
		}
		if c.Postgres.MinConns > c.Postgres.MaxConns {
			errs = append(errs, errors.New("postgres.min_conns cannot exceed postgres.max_conns"))
		}
	case "memory":
	default:
		errs = append(errs, fmt.Errorf("postgres.mode %q must be \"postgres\" or \"memory\"", c.Postgres.Mode))
	}

	switch c.Session.ResumeMismatchPolicy {
	case "reject", "create_new":
	default:
		errs = append(errs, fmt.Errorf("session.resume_mismatch_policy %q must be \"reject\" or \"create_new\"", c.Session.ResumeMismatchPolicy))
	}

	if c.Audio.SampleRate != 48000 {
		errs = append(errs, fmt.Errorf("audio.sample_rate must be 48000 for Opus WebRTC, got %d", c.Audio.SampleRate))
	}
	if c.Audio.Channels != 1 {
		errs = append(errs, fmt.Errorf("audio.channels must be 1, got %d", c.Audio.Channels))
	}

	if c.Memory.SummaryLowWatermark >= c.Memory.SummaryHighWatermark || c.Memory.SummaryHighWatermark > 1.0 {
		errs = append(errs, errors.New("memory summary watermarks must satisfy 0 < low < high <= 1.0"))
	}

	for name, p := range map[string]*ProviderConfig{
		"stt":         c.Providers.STT,
		"llm":         c.Providers.LLM,
		"summary_llm": c.Providers.SummaryLLM,
		"tts":         c.Providers.TTS,
		"embedding":   c.Providers.Embedding,
	} {
		if p == nil {
			continue
		}
		if strings.TrimSpace(p.Kind) == "" {
			errs = append(errs, fmt.Errorf("providers.%s.kind is required", name))
		}
		if strings.TrimSpace(p.Endpoint) == "" {
			errs = append(errs, fmt.Errorf("providers.%s.endpoint is required", name))
		}
		if p.Transport != "" {
			switch p.Transport {
			case "http", "sse", "chunked", "websocket":
			default:
				errs = append(errs, fmt.Errorf("providers.%s.transport %q invalid", name, p.Transport))
			}
		}
	}

	return errors.Join(errs...)
}
