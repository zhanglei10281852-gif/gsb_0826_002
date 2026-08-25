package circuit

import (
	"path/filepath"
	"testing"
	"time"
)

func TestRegistry_ReapIdle(t *testing.T) {
	now := time.Now()
	clock := &now
	reg := NewRegistry(BreakerConfig{FailureThreshold: 5, Cooldown: time.Second, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	reg.Get("a")
	reg.Get("b")

	*clock = clock.Add(5 * time.Minute)
	reg.Get("b")

	reaped := reg.ReapIdle(time.Minute)
	if reaped != 1 {
		t.Fatalf("expected 1 reaped, got %d", reaped)
	}
	if reg.Size() != 1 {
		t.Fatalf("expected 1 remaining, got %d", reg.Size())
	}
	if _, ok := reg.Snapshot()["b"]; !ok {
		t.Fatal("b should remain after recent access")
	}
}

func TestRegistry_DoesNotReapInFlight(t *testing.T) {
	now := time.Now()
	clock := &now
	reg := NewRegistry(BreakerConfig{FailureThreshold: 5, Cooldown: 10 * time.Millisecond, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	b := reg.Get("a")
	*clock = clock.Add(15 * time.Millisecond)
	d, _ := b.Allow()
	if d != DecisionAllow {
		t.Fatal("expected allow")
	}

	*clock = clock.Add(10 * time.Minute)
	reaped := reg.ReapIdle(time.Minute)
	if reaped != 0 {
		t.Fatalf("expected 0 reaped while in-flight, got %d", reaped)
	}
}

func TestRegistry_DoesNotReapHalfOpen(t *testing.T) {
	now := time.Now()
	clock := &now
	reg := NewRegistry(BreakerConfig{FailureThreshold: 1, Cooldown: 10 * time.Millisecond, HalfOpenMaxProbes: 1}, func() time.Time {
		return *clock
	})

	b := reg.Get("a")
	_, report := b.Allow()
	report(false)

	*clock = clock.Add(20 * time.Millisecond)
	d, _ := b.Allow()
	if d != DecisionAllow {
		t.Fatal("expected half-open allow")
	}

	*clock = clock.Add(10 * time.Minute)
	reaped := reg.ReapIdle(time.Minute)
	if reaped != 0 {
		t.Fatalf("expected 0 reaped in half-open, got %d", reaped)
	}
}

func TestRegistry_PersistAndLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	now := time.Now()
	reg := NewRegistry(BreakerConfig{FailureThreshold: 3, Cooldown: 30 * time.Second, HalfOpenMaxProbes: 1}, func() time.Time { return now })
	b := reg.Get("target-a")
	for i := 0; i < 3; i++ {
		_, report := b.Allow()
		report(false)
	}
	if err := reg.Save(path); err != nil {
		t.Fatalf("save: %v", err)
	}

	reg2 := NewRegistry(BreakerConfig{FailureThreshold: 3, Cooldown: 30 * time.Second, HalfOpenMaxProbes: 1}, func() time.Time { return now })
	if err := reg2.Load(path); err != nil {
		t.Fatalf("load: %v", err)
	}
	snap := reg2.Get("target-a").Snapshot()
	if snap.State != StateOpen {
		t.Fatalf("expected restored state open, got %s", snap.State)
	}
	if snap.ConsecutiveFailures != 3 {
		t.Fatalf("expected 3 failures, got %d", snap.ConsecutiveFailures)
	}
}

func TestRegistry_LoadExpiredOpenBecomesHalfOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	now := time.Now()
	reg := NewRegistry(BreakerConfig{FailureThreshold: 1, Cooldown: 30 * time.Second, HalfOpenMaxProbes: 1}, func() time.Time { return now })
	b := reg.Get("x")
	_, report := b.Allow()
	report(false)
	_ = reg.Save(path)

	future := now.Add(5 * time.Minute)
	reg2 := NewRegistry(BreakerConfig{FailureThreshold: 1, Cooldown: 30 * time.Second, HalfOpenMaxProbes: 1}, func() time.Time { return future })
	_ = reg2.Load(path)
	snap := reg2.Get("x").Snapshot()
	if snap.State != StateHalfOpen {
		t.Fatalf("expected half-open after cooldown elapsed, got %s", snap.State)
	}
}
