package observability

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
)

var (
	reBearerSecret = regexp.MustCompile(`(?i)(bearer\s+)[a-z0-9._\-+/=]+`)
	reQuerySecret  = regexp.MustCompile(`(?i)((?:api[_-]?key|token|secret|password|auth)=)[^&\s"']+`)
	reDSNPassword  = regexp.MustCompile(`(postgres(?:ql)?://[^:/\s]+:)[^@\s]+(@)`)
)

// SanitizeLogString scrubs Bearer tokens, secret query parameters, and DSN passwords.
func SanitizeLogString(s string) string {
	s = reBearerSecret.ReplaceAllString(s, "${1}[REDACTED]")
	s = reQuerySecret.ReplaceAllString(s, "${1}[REDACTED]")
	s = reDSNPassword.ReplaceAllString(s, "${1}[REDACTED]${2}")
	return s
}

func isSecretKey(key string) bool {
	lk := strings.ToLower(strings.TrimSpace(key))
	switch lk {
	case "api_key", "apikey", "token", "access_token", "livekit_token", "secret", "api_secret",
		"token_signing_secret", "password", "authorization", "cookie", "credential", "credentials", "private_key":
		return true
	}
	return strings.Contains(lk, "secret") ||
		strings.Contains(lk, "password") ||
		strings.Contains(lk, "api_key") ||
		strings.HasSuffix(lk, "_token")
}

func isTextContentKey(key string) bool {
	lk := strings.ToLower(strings.TrimSpace(key))
	switch lk {
	case "transcript", "user_text", "assistant_text", "response_text", "spoken_text",
		"prompt", "system_prompt", "content", "summary", "messages", "fact", "facts", "raw_text":
		return true
	}
	return false
}

// RedactingHandler wraps an slog.Handler and redacts credentials, secrets, and raw conversation text
// from structured log records before forwarding to the inner handler.
type RedactingHandler struct {
	inner slog.Handler
}

// NewRedactingHandler wraps inner with automatic secret and conversation-text redaction.
func NewRedactingHandler(inner slog.Handler) *RedactingHandler {
	return &RedactingHandler{inner: inner}
}

func (h *RedactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *RedactingHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, SanitizeLogString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(redactAttr(a))
		return true
	})
	return h.inner.Handle(ctx, clean)
}

func (h *RedactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = redactAttr(a)
	}
	return &RedactingHandler{inner: h.inner.WithAttrs(redacted)}
}

func (h *RedactingHandler) WithGroup(name string) slog.Handler {
	return &RedactingHandler{inner: h.inner.WithGroup(name)}
}

func redactAttr(a slog.Attr) slog.Attr {
	if isSecretKey(a.Key) {
		return slog.String(a.Key, "[REDACTED]")
	}
	if isTextContentKey(a.Key) {
		return slog.String(a.Key, "[REDACTED_TEXT]")
	}
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindString:
		return slog.String(a.Key, SanitizeLogString(v.String()))
	case slog.KindGroup:
		grp := v.Group()
		out := make([]slog.Attr, len(grp))
		for i, sub := range grp {
			out[i] = redactAttr(sub)
		}
		return slog.GroupAttrs(a.Key, out...)
	case slog.KindAny:
		if err, ok := v.Any().(error); ok && err != nil {
			return slog.String(a.Key, SanitizeLogString(err.Error()))
		}
	}
	return a
}
