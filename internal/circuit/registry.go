package circuit

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

type Registry struct {
	cfg BreakerConfig
	now func() time.Time

	mu       sync.RWMutex
	breakers map[string]*Breaker
}

func NewRegistry(cfg BreakerConfig, now func() time.Time) *Registry {
	if now == nil {
		now = time.Now
	}
	return &Registry{
		cfg:      cfg,
		now:      now,
		breakers: make(map[string]*Breaker),
	}
}

func (r *Registry) Get(key string) *Breaker {
	r.mu.RLock()
	b, ok := r.breakers[key]
	r.mu.RUnlock()
	if ok {
		b.touch(r.now())
		return b
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok = r.breakers[key]; ok {
		b.touch(r.now())
		return b
	}
	b = NewBreaker(key, r.cfg, r.now)
	r.breakers[key] = b
	return b
}

func (r *Registry) Snapshot() map[string]Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]Snapshot, len(r.breakers))
	for k, b := range r.breakers {
		out[k] = b.Snapshot()
	}
	return out
}

func (r *Registry) SortedSnapshots() []Snapshot {
	r.mu.RLock()
	keys := make([]string, 0, len(r.breakers))
	for k := range r.breakers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	snaps := make([]Snapshot, 0, len(keys))
	for _, k := range keys {
		snaps = append(snaps, r.breakers[k].Snapshot())
	}
	r.mu.RUnlock()
	return snaps
}

func (r *Registry) ReapIdle(ttl time.Duration) int {
	cutoff := r.now().Add(-ttl)
	r.mu.Lock()
	defer r.mu.Unlock()

	reaped := 0
	for k, b := range r.breakers {
		snap := b.Snapshot()
		if snap.InFlight > 0 {
			continue
		}
		if snap.State == StateHalfOpen {
			continue
		}
		if b.LastAccess().Before(cutoff) {
			delete(r.breakers, k)
			reaped++
		}
	}
	return reaped
}

func (r *Registry) StartReaper(interval time.Duration, ttl time.Duration) chan struct{} {
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				r.ReapIdle(ttl)
			}
		}
	}()
	return stop
}

func (r *Registry) Size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.breakers)
}

func (r *Registry) Save(path string) error {
	r.mu.RLock()
	states := make(map[string]PersistedState, len(r.breakers))
	for k, b := range r.breakers {
		states[k] = b.Persisted()
	}
	r.mu.RUnlock()

	data, err := json.MarshalIndent(states, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("write state: %w", err)
	}
	return os.Rename(tmp, path)
}

func (r *Registry) Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read state: %w", err)
	}
	var states map[string]PersistedState
	if err := json.Unmarshal(data, &states); err != nil {
		return fmt.Errorf("parse state: %w", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for k, s := range states {
		b := NewBreaker(k, r.cfg, r.now)
		if s.State == StateOpen && !s.OpenedAt.IsZero() {
			elapsed := r.now().Sub(s.OpenedAt)
			if elapsed >= r.cfg.Cooldown {
				s.State = StateHalfOpen
			}
		}
		b.Restore(s)
		r.breakers[k] = b
	}
	return nil
}
