package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/yourname/dolores/internal/config"
)

var (
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrInvalidToken       = errors.New("invalid or expired access token")
)

type Identity struct {
	AccountID string
}

type AccessToken struct {
	Token     string    `json:"access_token"`
	TokenType string    `json:"token_type"`
	ExpiresAt time.Time `json:"expires_at"`
	AccountID string    `json:"account_id"`
}

// Authenticator abstracts credential verification and short-lived access token issuance
// so API-key auth can be replaced with OAuth/OIDC later without changing handlers.
type Authenticator interface {
	ExchangeAPIKey(ctx context.Context, apiKey string) (AccessToken, error)
	VerifyAccessToken(ctx context.Context, token string) (Identity, error)
}

type apiKeyEntry struct {
	accountID string
	keySHA256 [32]byte
}

type accessClaims struct {
	TokenType string `json:"typ"`
	jwt.RegisteredClaims
}

// HMACAuthenticator validates configured per-account API keys and mints short-lived HS256 JWTs.
type HMACAuthenticator struct {
	signingKey []byte
	ttl        time.Duration
	keys       []apiKeyEntry
}

func NewHMACAuthenticator(signingSecret string, ttl time.Duration, apiKeys []config.APIKeyConfig) (*HMACAuthenticator, error) {
	if len(signingSecret) < 16 {
		return nil, errors.New("token_signing_secret must be at least 16 bytes")
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	entries := make([]apiKeyEntry, 0, len(apiKeys))
	for _, k := range apiKeys {
		entries = append(entries, apiKeyEntry{
			accountID: k.AccountID,
			keySHA256: sha256.Sum256([]byte(k.Key)),
		})
	}
	return &HMACAuthenticator{
		signingKey: []byte(signingSecret),
		ttl:        ttl,
		keys:       entries,
	}, nil
}

func (a *HMACAuthenticator) ExchangeAPIKey(_ context.Context, rawKey string) (AccessToken, error) {
	if rawKey == "" {
		return AccessToken{}, ErrInvalidCredentials
	}
	candidate := sha256.Sum256([]byte(rawKey))
	var matchedAccount string
	for _, entry := range a.keys {
		if subtle.ConstantTimeCompare(candidate[:], entry.keySHA256[:]) == 1 {
			matchedAccount = entry.accountID
		}
	}
	if matchedAccount == "" {
		return AccessToken{}, ErrInvalidCredentials
	}

	now := time.Now().UTC()
	exp := now.Add(a.ttl)
	claims := accessClaims{
		TokenType: "access",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "dolores-api",
			Subject:   matchedAccount,
			ID:        uuid.NewString(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(a.signingKey)
	if err != nil {
		return AccessToken{}, fmt.Errorf("sign access token: %w", err)
	}
	return AccessToken{
		Token:     signed,
		TokenType: "Bearer",
		ExpiresAt: exp,
		AccountID: matchedAccount,
	}, nil
}

func (a *HMACAuthenticator) VerifyAccessToken(_ context.Context, tokenStr string) (Identity, error) {
	if tokenStr == "" {
		return Identity{}, ErrInvalidToken
	}
	var claims accessClaims
	parsed, err := jwt.ParseWithClaims(
		tokenStr,
		&claims,
		func(t *jwt.Token) (any, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
			}
			return a.signingKey, nil
		},
		jwt.WithIssuer("dolores-api"),
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
	)
	if err != nil || !parsed.Valid || claims.TokenType != "access" || claims.Subject == "" {
		return Identity{}, ErrInvalidToken
	}
	return Identity{AccountID: claims.Subject}, nil
}

// HashKeyHex returns SHA-256 hex for safe log diagnostics without exposing secrets.
func HashKeyHex(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:6])
}
