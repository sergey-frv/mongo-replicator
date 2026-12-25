package verify

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

// limiter is a token bucket for --rate: the capacity and the refill are rate tokens per second, one
// token is one requested source document (S1 and S2 both count). The clock is replaceable: now is
// the current time, after is a timer.
type limiter struct {
	rate  float64
	now   func() time.Time
	after func(time.Duration) <-chan time.Time

	mu     sync.Mutex
	tokens float64 // a negative value is the debt of those that have reserved
	last   time.Time
}

func newLimiter(rate int, now func() time.Time, after func(time.Duration) <-chan time.Time) *limiter {
	return &limiter{rate: float64(rate), now: now, after: after, tokens: float64(rate), last: now()}
}

// wait waits for n tokens. The tokens are reserved at once, in the order of the calls, and only the
// debt is waited for: a batch is not overtaken by smaller ones. Cancellation by the context returns
// the reservation. n greater than the capacity is an error of the caller: a batch is limited to
// min(maxBatch, rate).
func (l *limiter) wait(ctx context.Context, n int) error {
	if float64(n) > l.rate {
		return fmt.Errorf("requested %d tokens with a capacity of %.0f", n, l.rate)
	}
	l.mu.Lock()
	now := l.now()
	l.tokens = min(l.rate, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
	l.tokens -= float64(n)
	debt := -l.tokens
	l.mu.Unlock()
	if debt <= 0 {
		return nil
	}
	select {
	case <-l.after(time.Duration(math.Ceil(debt / l.rate * float64(time.Second)))):
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		l.tokens += float64(n)
		l.mu.Unlock()
		return ctx.Err()
	}
}
