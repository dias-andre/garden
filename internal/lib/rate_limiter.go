package lib

import (
	"context"
	"sync"
	"time"
)

const burstWindow = 10 * time.Millisecond

type RateLimiter struct {
	mu         sync.Mutex
	tokens     float64
	maxTokens  float64
	fillRate   float64
	lastUpdate time.Time
}

func NewRateLimiter(limit int, interval time.Duration) *RateLimiter {
	// a zero rate would make Wait compute an overflowing delay and not wait at all
	if limit <= 0 || interval <= 0 {
		panic("garden: rate limit items and interval must be positive")
	}
	rate := float64(limit) / interval.Seconds()
	// The bucket holds a single token, so starts are spaced out instead of coming
	// in a burst of limit followed by the refill. At high rates it holds 10ms
	// worth of tokens, or the lateness of the timers would lower the throughput.
	burst := max(1, rate*burstWindow.Seconds())
	return &RateLimiter{
		tokens:     burst,
		maxTokens:  burst,
		fillRate:   rate,
		lastUpdate: time.Now(),
	}
}

func (r *RateLimiter) Wait(ctx context.Context) error {
	r.mu.Lock()

	now := time.Now()
	elapsed := now.Sub(r.lastUpdate).Seconds()

	if elapsed > 0 {
		r.tokens += elapsed * r.fillRate
		if r.tokens > r.maxTokens {
			r.tokens = r.maxTokens
		}
		r.lastUpdate = now
	}

	r.tokens -= 1.0

	var waitTime time.Duration
	if r.tokens < 0 {
		deficit := -r.tokens
		waitTime = time.Duration((deficit / r.fillRate) * float64(time.Second))
	}

	r.mu.Unlock()

	if waitTime > 0 {
		select {
		case <-time.After(waitTime):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}
