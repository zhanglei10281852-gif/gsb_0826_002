package circuit

import (
	"sync"
	"time"
)

type State string

const (
	StateClosed   State = "closed"
	StateOpen     State = "open"
	StateHalfOpen State = "half_open"
)

type Decision int

const (
	DecisionAllow Decision = iota
	DecisionReject
)

type Snapshot struct {
	Key                 string    `json:"key"`
	State               State     `json:"state"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	OpenedAt            time.Time `json:"opened_at,omitempty"`
	ProbesInFlight      int       `json:"probes_in_flight"`
	InFlight            int       `json:"in_flight"`
	LastAccess          time.Time `json:"last_access"`
	TotalSuccesses      int64     `json:"total_successes"`
	TotalFailures       int64     `json:"total_failures"`
	TotalRejections     int64     `json:"total_rejections"`
}

type BreakerConfig struct {
	FailureThreshold  int
	Cooldown          time.Duration
	HalfOpenMaxProbes int
}

type Breaker struct {
	key  string
	cfg  BreakerConfig
	now  func() time.Time

	mu                  sync.Mutex
	state               State
	consecutiveFailures int
	openedAt            time.Time
	probesInFlight      int
	inFlight            int
	lastAccess          time.Time

	totalSuccesses  int64
	totalFailures   int64
	totalRejections int64
}

func NewBreaker(key string, cfg BreakerConfig, now func() time.Time) *Breaker {
	if now == nil {
		now = time.Now
	}
	return &Breaker{
		key:        key,
		cfg:        cfg,
		now:        now,
		state:      StateClosed,
		lastAccess: now(),
	}
}

func (b *Breaker) Key() string { return b.key }

func (b *Breaker) touch(t time.Time) {
	b.mu.Lock()
	b.lastAccess = t
	b.mu.Unlock()
}

func (b *Breaker) Allow() (Decision, func(success bool)) {
	b.mu.Lock()
	b.lastAccess = b.now()

	switch b.state {
	case StateClosed:
		b.inFlight++
		b.mu.Unlock()
		return DecisionAllow, b.report

	case StateOpen:
		if b.now().Sub(b.openedAt) >= b.cfg.Cooldown {
			b.state = StateHalfOpen
			b.probesInFlight = 1
			b.inFlight++
			b.mu.Unlock()
			return DecisionAllow, b.report
		}
		b.totalRejections++
		b.mu.Unlock()
		return DecisionReject, nil

	case StateHalfOpen:
		if b.probesInFlight < b.cfg.HalfOpenMaxProbes {
			b.probesInFlight++
			b.inFlight++
			b.mu.Unlock()
			return DecisionAllow, b.report
		}
		b.totalRejections++
		b.mu.Unlock()
		return DecisionReject, nil
	}

	b.mu.Unlock()
	return DecisionReject, nil
}

func (b *Breaker) report(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.inFlight--
	if b.inFlight < 0 {
		b.inFlight = 0
	}

	if b.state == StateHalfOpen {
		b.probesInFlight--
		if b.probesInFlight < 0 {
			b.probesInFlight = 0
		}
	}

	if success {
		b.totalSuccesses++
		b.consecutiveFailures = 0
		if b.state == StateHalfOpen {
			b.state = StateClosed
		}
		return
	}

	b.totalFailures++
	b.consecutiveFailures++

	switch b.state {
	case StateClosed:
		if b.consecutiveFailures >= b.cfg.FailureThreshold {
			b.trip()
		}
	case StateHalfOpen:
		b.trip()
	}
}

func (b *Breaker) trip() {
	b.state = StateOpen
	b.openedAt = b.now()
	b.probesInFlight = 0
}

func (b *Breaker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{
		Key:                 b.key,
		State:               b.state,
		ConsecutiveFailures: b.consecutiveFailures,
		OpenedAt:            b.openedAt,
		ProbesInFlight:      b.probesInFlight,
		InFlight:            b.inFlight,
		LastAccess:          b.lastAccess,
		TotalSuccesses:      b.totalSuccesses,
		TotalFailures:       b.totalFailures,
		TotalRejections:     b.totalRejections,
	}
}

func (b *Breaker) LastAccess() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastAccess
}

type PersistedState struct {
	State               State     `json:"state"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	OpenedAt            time.Time `json:"opened_at"`
	TotalSuccesses      int64     `json:"total_successes"`
	TotalFailures       int64     `json:"total_failures"`
	TotalRejections     int64     `json:"total_rejections"`
}

func (b *Breaker) Persisted() PersistedState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return PersistedState{
		State:               b.state,
		ConsecutiveFailures: b.consecutiveFailures,
		OpenedAt:            b.openedAt,
		TotalSuccesses:      b.totalSuccesses,
		TotalFailures:       b.totalFailures,
		TotalRejections:     b.totalRejections,
	}
}

func (b *Breaker) Restore(s PersistedState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = s.State
	b.consecutiveFailures = s.ConsecutiveFailures
	b.openedAt = s.OpenedAt
	b.totalSuccesses = s.TotalSuccesses
	b.totalFailures = s.TotalFailures
	b.totalRejections = s.TotalRejections
	b.probesInFlight = 0
}
