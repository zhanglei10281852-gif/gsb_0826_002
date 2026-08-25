package main

import (
	"sync"
	"time"
)

// BreakerState 熔断器状态机：关闭（正常）→ 打开（隔离）→ 半开（单探测）。
type BreakerState int

const (
	StateClosed BreakerState = iota
	StateOpen
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	}
	return "unknown"
}

// Breaker 是单个上游目标的熔断器。所有方法并发安全。
// 语义：
//   - closed：正常放行；连续失败达到阈值后打开。
//   - open：快速拒绝，并返回剩余冷却时间作为可观察的重试提示。
//   - 冷却结束后的第一个 Allow 调用进入 half-open 并获得唯一的探测许可；
//     探测在途期间其它请求一律被拒绝，保证同一时刻只有一个探测请求。
//   - 探测成功 → closed；探测失败 → 重新 open，冷却计时重新开始。
type Breaker struct {
	mu             sync.Mutex
	threshold      int
	cooldown       time.Duration
	state          BreakerState
	failures       int
	openedAt       time.Time
	probeInFlight  bool
	stateChangedAt time.Time
}

func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{
		threshold:      threshold,
		cooldown:       cooldown,
		state:          StateClosed,
		stateChangedAt: time.Now(),
	}
}

// Allow 尝试获取一次请求许可。
// 返回 retryAfter（拒绝时建议的重试等待时间，供 Retry-After 使用）与是否放行。
// 放行的调用方必须在请求结束后调用 Report。
func (b *Breaker) Allow() (retryAfter time.Duration, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	switch b.state {
	case StateClosed:
		return 0, true
	case StateOpen:
		rem := b.cooldown - now.Sub(b.openedAt)
		if rem > 0 {
			return rem, false
		}
		// 冷却结束：进入半开并发出唯一探测许可。
		b.state = StateHalfOpen
		b.stateChangedAt = now
		b.probeInFlight = true
		return 0, true
	case StateHalfOpen:
		if b.probeInFlight {
			// 探测在途，拒绝其它请求；提示按完整冷却时间重试。
			return b.cooldown, false
		}
		b.probeInFlight = true
		return 0, true
	}
	return 0, true
}

// Report 上报一次已放行请求的结果。
func (b *Breaker) Report(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	switch b.state {
	case StateHalfOpen:
		b.probeInFlight = false
		if success {
			b.state = StateClosed
			b.failures = 0
			b.stateChangedAt = now
		} else {
			b.state = StateOpen
			b.openedAt = now
			b.stateChangedAt = now
		}
	case StateClosed:
		if success {
			b.failures = 0
		} else {
			b.failures++
			if b.failures >= b.threshold {
				b.state = StateOpen
				b.openedAt = now
				b.stateChangedAt = now
			}
		}
	case StateOpen:
		// 打开放行前已发出的请求此时才返回：失败则延长冷却起点。
		if !success {
			b.openedAt = now
		}
	}
}

// Snapshot 返回状态观测所需的只读快照。
func (b *Breaker) Snapshot() (state BreakerState, failures int, retryAfter time.Duration, since time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var ra time.Duration
	if b.state == StateOpen {
		if rem := b.cooldown - time.Since(b.openedAt); rem > 0 {
			ra = rem
		}
	} else if b.state == StateHalfOpen && b.probeInFlight {
		ra = b.cooldown
	}
	return b.state, b.failures, ra, b.stateChangedAt
}
