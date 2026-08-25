package circuit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreaker_ClosedAllows(t *testing.T) {
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 3, Cooldown: time.Second, HalfOpenMaxProbes: 1}, time.Now)
	d, _ := b.Allow()
	if d != DecisionAllow {
		t.Fatalf("expected allow in closed state")
	}
}

func TestBreaker_TripsAfterThreshold(t *testing.T) {
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 3, Cooldown: time.Second, HalfOpenMaxProbes: 1}, time.Now)
	for i := 0; i < 3; i++ {
		d, report := b.Allow()
		if d != DecisionAllow {
			t.Fatalf("attempt %d: expected allow, got reject", i)
		}
		report(false)
	}
	d, _ := b.Allow()
	if d != DecisionReject {
		t.Fatalf("expected reject after threshold, state=%s", b.Snapshot().State)
	}
}

func TestBreaker_SuccessResetsFailures(t *testing.T) {
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 3, Cooldown: time.Second, HalfOpenMaxProbes: 1}, time.Now)
	for i := 0; i < 2; i++ {
		_, report := b.Allow()
		report(false)
	}
	_, report := b.Allow()
	report(true)
	d, _ := b.Allow()
	if d != DecisionAllow {
		t.Fatal("expected allow after success reset")
	}
	if b.Snapshot().ConsecutiveFailures != 0 {
		t.Fatal("expected failures reset to 0")
	}
}

func TestBreaker_HalfOpenSingleProbe(t *testing.T) {
	now := time.Now()
	clock := &now
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 1, Cooldown: 100 * time.Millisecond, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	_, report := b.Allow()
	report(false)

	if d, _ := b.Allow(); d != DecisionReject {
		t.Fatal("expected open/reject")
	}

	*clock = clock.Add(150 * time.Millisecond)

	d, report1 := b.Allow()
	if d != DecisionAllow {
		t.Fatal("expected first probe allowed in half-open")
	}
	if b.Snapshot().State != StateHalfOpen {
		t.Fatalf("expected half-open, got %s", b.Snapshot().State)
	}

	d2, _ := b.Allow()
	if d2 != DecisionReject {
		t.Fatal("expected second probe rejected while one in flight")
	}

	report1(true)
	if b.Snapshot().State != StateClosed {
		t.Fatalf("expected closed after successful probe, got %s", b.Snapshot().State)
	}
}

func TestBreaker_HalfOpenFailureRetrips(t *testing.T) {
	now := time.Now()
	clock := &now
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 1, Cooldown: 100 * time.Millisecond, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	_, report := b.Allow()
	report(false)

	*clock = clock.Add(150 * time.Millisecond)
	_, report2 := b.Allow()
	report2(false)

	if b.Snapshot().State != StateOpen {
		t.Fatalf("expected open after failed probe, got %s", b.Snapshot().State)
	}
}

func TestBreaker_ConcurrentHalfOpenProbes(t *testing.T) {
	now := time.Now()
	clock := &now
	b := NewBreaker("k", BreakerConfig{FailureThreshold: 1, Cooldown: 50 * time.Millisecond, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	_, report := b.Allow()
	report(false)
	*clock = clock.Add(60 * time.Millisecond)

	var allowed int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, _ := b.Allow()
			if d == DecisionAllow {
				atomic.AddInt64(&allowed, 1)
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	close(start)
	wg.Wait()

	if allowed != 1 {
		t.Fatalf("expected exactly 1 probe allowed concurrently in half-open, got %d", allowed)
	}
}

func TestBreaker_IndependenceBetweenKeys(t *testing.T) {
	reg := NewRegistry(BreakerConfig{FailureThreshold: 2, Cooldown: time.Second, HalfOpenMaxProbes: 1}, time.Now)
	b1 := reg.Get("a")
	b2 := reg.Get("b")

	for i := 0; i < 2; i++ {
		_, report := b1.Allow()
		report(false)
	}
	if d, _ := b1.Allow(); d != DecisionReject {
		t.Fatal("b1 should be open")
	}
	if d, _ := b2.Allow(); d != DecisionAllow {
		t.Fatal("b2 should still be closed (isolated)")
	}
}
