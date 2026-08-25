package main

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"
)

// TargetState 是一个实际解析出的上游目标的独立运行状态。
// 每个目标拥有独立的熔断器与统计信息，互不影响（目标隔离）。
type TargetState struct {
	Key    string // 规范化的目标标识，如 "http://127.0.0.1:9001"
	Static bool   // 静态配置目标永不回收；动态目标受 LRU/TTL 回收约束

	breaker *Breaker

	inflight       atomic.Int64 // 在途请求数；非零时不可回收
	totalRequests  atomic.Int64
	totalFailures  atomic.Int64

	mu        sync.Mutex
	lastUsed  time.Time
	lastError string
	lruElem   *list.Element
}

func (t *TargetState) markUsed() {
	t.mu.Lock()
	t.lastUsed = time.Now()
	t.mu.Unlock()
}

func (t *TargetState) recordFailure(err error) {
	t.totalFailures.Add(1)
	t.mu.Lock()
	t.lastError = err.Error()
	t.mu.Unlock()
}

// TargetSnapshot 是状态观测接口返回的只读视图。
type TargetSnapshot struct {
	Key                 string    `json:"key"`
	Static              bool      `json:"static"`
	State               string    `json:"state"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	TotalRequests       int64     `json:"total_requests"`
	TotalFailures       int64     `json:"total_failures"`
	Inflight            int64     `json:"inflight"`
	RetryAfterSeconds   float64   `json:"retry_after_seconds"`
	LastUsed            time.Time `json:"last_used"`
	StateChangedAt      time.Time `json:"state_changed_at"`
	LastError           string    `json:"last_error,omitempty"`
}

func (t *TargetState) Snapshot() TargetSnapshot {
	state, failures, ra, changed := t.breaker.Snapshot()
	t.mu.Lock()
	lastUsed, lastErr := t.lastUsed, t.lastError
	t.mu.Unlock()
	return TargetSnapshot{
		Key:                 t.Key,
		Static:              t.Static,
		State:               state.String(),
		ConsecutiveFailures: failures,
		TotalRequests:       t.totalRequests.Load(),
		TotalFailures:       t.totalFailures.Load(),
		Inflight:            t.inflight.Load(),
		RetryAfterSeconds:   ra.Seconds(),
		LastUsed:            lastUsed,
		StateChangedAt:      changed,
		LastError:           lastErr,
	}
}

// Registry 维护所有上游目标状态，并对动态目标做有界回收（LRU 上限 + 空闲 TTL）。
type Registry struct {
	mu      sync.Mutex
	entries map[string]*TargetState
	lru     *list.List // 前端为最近使用；元素类型 *TargetState

	maxDynamic int
	idleTTL    time.Duration

	breakerCfg BreakerSettings

	stopCh  chan struct{}
	stopped chan struct{}
}

func NewRegistry(bcfg BreakerSettings, rcfg RegistrySettings) *Registry {
	r := &Registry{
		entries:    make(map[string]*TargetState),
		lru:        list.New(),
		maxDynamic: rcfg.MaxDynamicTargets,
		idleTTL:    rcfg.IdleTTL.Std(),
		breakerCfg: bcfg,
		stopCh:     make(chan struct{}),
		stopped:    make(chan struct{}),
	}
	go r.sweepLoop(rcfg.SweepInterval.Std())
	return r
}

// Get 返回指定目标的运行状态，不存在则创建。动态目标受容量上限约束（LRU 淘汰）。
func (r *Registry) Get(key string, static bool) *TargetState {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t, ok := r.entries[key]; ok {
		r.lru.MoveToFront(t.lruElem)
		return t
	}
	t := &TargetState{
		Key:      key,
		Static:   static,
		breaker:  NewBreaker(r.breakerCfg.FailureThreshold, r.breakerCfg.Cooldown.Std()),
		lastUsed: time.Now(),
	}
	t.lruElem = r.lru.PushFront(t)
	r.entries[key] = t
	if !static {
		r.evictOverflowLocked()
	}
	return t
}

// evictOverflowLocked 在动态目标超上限时淘汰最久未使用且可回收的条目。
func (r *Registry) evictOverflowLocked() {
	for r.dynamicCountLocked() > r.maxDynamic {
		if !r.evictOneLocked(func(t *TargetState) bool { return !t.Static && r.reclaimable(t, 0) }) {
			return // 没有可淘汰的动态条目（全部在途），允许暂时超限
		}
	}
}

func (r *Registry) reclaimable(t *TargetState, idle time.Duration) bool {
	if t.Static || t.inflight.Load() > 0 {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return idle == 0 || time.Since(t.lastUsed) >= idle
}

func (r *Registry) evictOneLocked(match func(*TargetState) bool) bool {
	for e := r.lru.Back(); e != nil; e = e.Prev() {
		t := e.Value.(*TargetState)
		if match(t) {
			r.lru.Remove(e)
			delete(r.entries, t.Key)
			return true
		}
	}
	return false
}

func (r *Registry) dynamicCountLocked() int {
	n := 0
	for _, t := range r.entries {
		if !t.Static {
			n++
		}
	}
	return n
}

// sweepLoop 周期性回收空闲超过 TTL 的动态目标状态。
func (r *Registry) sweepLoop(interval time.Duration) {
	defer close(r.stopped)
	if interval <= 0 {
		interval = 30 * time.Second
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-tick.C:
			r.sweep()
		}
	}
}

func (r *Registry) sweep() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		if !r.evictOneLocked(func(t *TargetState) bool { return !t.Static && r.reclaimable(t, r.idleTTL) }) {
			return
		}
	}
}

// Close 停止回收协程，释放资源（优雅停机的一部分）。
func (r *Registry) Close() {
	close(r.stopCh)
	<-r.stopped
}

// Snapshots 返回全部目标状态的只读快照。
func (r *Registry) Snapshots() []TargetSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]TargetSnapshot, 0, len(r.entries))
	for e := r.lru.Front(); e != nil; e = e.Next() {
		out = append(out, e.Value.(*TargetState).Snapshot())
	}
	return out
}

// Len 返回当前目标状态数量（测试与观测用）。
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}
