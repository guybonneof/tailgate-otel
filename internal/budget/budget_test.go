package budget

import (
	"testing"
	"time"
)

func TestAllowConsumesAndRefills(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	b := newBudget(100, func() time.Time { return clock })

	if !b.Allow(80) {
		t.Fatal("first burst should fit")
	}
	if b.Allow(80) {
		t.Fatal("second burst should exceed the bucket")
	}
	if !b.Allow(1) {
		t.Fatal("leftover 20 tokens should cover one span")
	}
	if b.Allow(30) {
		t.Fatal("19 remaining tokens must not cover 30 spans")
	}

	clock = clock.Add(500 * time.Millisecond)
	if !b.Allow(60) {
		t.Fatal("half a second of refill should cover 60 of 100")
	}
}

func TestRejectDoesNotConsume(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	b := newBudget(10, func() time.Time { return clock })

	if b.Allow(25) {
		t.Fatal("single trace larger than the bucket must be rejected")
	}
	if !b.Allow(10) {
		t.Fatal("full bucket still available after a rejected trace")
	}
}

func TestRefillCapsAtLimit(t *testing.T) {
	clock := time.Unix(1_700_000_000, 0)
	b := newBudget(10, func() time.Time { return clock })

	b.Allow(10)
	clock = clock.Add(time.Minute)
	if !b.Allow(10) {
		t.Fatal("bucket should be full again")
	}
	if b.Allow(5) {
		t.Fatal("refill must not exceed the one-second capacity")
	}
}

func TestNonPositiveSpans(t *testing.T) {
	b := New(5)
	if !b.Allow(0) || !b.Allow(-3) {
		t.Fatal("empty payloads always fit")
	}
}
