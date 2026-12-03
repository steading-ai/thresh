package exec

import (
	"math"
	"sync"
	"time"
)

// Bucket is a token bucket sized by a backend's Limits, which a backend
// uses to refuse Provision calls beyond its rate-limit hint.
type Bucket struct {
	limits Limits
	now    func() time.Time

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

// NewBucket returns a full bucket. now is the clock, time.Now when nil. A
// burst below 1 is taken as 1.
func NewBucket(l Limits, now func() time.Time) *Bucket {
	if now == nil {
		now = time.Now
	}
	l.Burst = max(l.Burst, 1)
	return &Bucket{limits: l, now: now, tokens: float64(l.Burst), last: now()}
}

// Take spends one token, or returns how long until one is available: a
// negative wait when the rate is not positive and none ever will be. A
// clock that steps backwards refills nothing.
func (b *Bucket) Take() (ok bool, wait time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if elapsed := now.Sub(b.last); elapsed > 0 {
		if b.limits.Rate > 0 {
			b.tokens = math.Min(float64(b.limits.Burst), b.tokens+elapsed.Seconds()*b.limits.Rate)
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	if b.limits.Rate <= 0 {
		return false, -1
	}
	return false, time.Duration(math.Ceil((1 - b.tokens) / b.limits.Rate * float64(time.Second)))
}
