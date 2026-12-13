// Package budget caps the span volume the proxy forwards, so a burst that
// slips past the policies cannot flood a downstream backend.
package budget

import "time"

// Budget is a token bucket counted in spans. The bucket holds one second of
// traffic; a forward is all-or-nothing, so large traces are either sent whole
// or dropped.
type Budget struct {
	limit  float64
	tokens float64
	now    func() time.Time
	last   time.Time
}

// New returns a budget allowing perSec spans per second. perSec must be > 0.
func New(perSec int) *Budget { return newBudget(perSec, time.Now) }

func newBudget(perSec int, now func() time.Time) *Budget {
	b := &Budget{limit: float64(perSec), tokens: float64(perSec), now: now}
	b.last = now()
	return b
}

// Allow consumes n tokens and reports whether the spans fit. Rejected spans
// cost nothing.
func (b *Budget) Allow(n int) bool {
	if n <= 0 {
		return true
	}
	now := b.now()
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += elapsed.Seconds() * b.limit
		if b.tokens > b.limit {
			b.tokens = b.limit
		}
		b.last = now
	}
	if float64(n) > b.tokens {
		return false
	}
	b.tokens -= float64(n)
	return true
}
