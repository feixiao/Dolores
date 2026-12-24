package api

import (
	"sync"

	"golang.org/x/time/rate"
)

// AccountRateLimiter enforces per-account token bucket rate limits.
type AccountRateLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	perSec   rate.Limit
	burst    int
}

func NewAccountRateLimiter(perMinute, burst int) *AccountRateLimiter {
	if perMinute <= 0 {
		perMinute = 10
	}
	if burst <= 0 {
		burst = 5
	}
	return &AccountRateLimiter{
		limiters: make(map[string]*rate.Limiter),
		perSec:   rate.Limit(float64(perMinute) / 60.0),
		burst:    burst,
	}
}

func (l *AccountRateLimiter) Allow(accountID string) bool {
	l.mu.Lock()
	lim, ok := l.limiters[accountID]
	if !ok {
		lim = rate.NewLimiter(l.perSec, l.burst)
		l.limiters[accountID] = lim
	}
	l.mu.Unlock()
	return lim.Allow()
}
