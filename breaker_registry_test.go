package main

import (
	"testing"
	"time"
)

func TestBreakerStateMachine(t *testing.T) {
	b := NewBreaker(2, 100*time.Millisecond)

	if _, ok := b.Allow(); !ok {
		t.Fatal("closed 状态应放行")
	}
	b.Report(false)
	if _, ok := b.Allow(); !ok {
		t.Fatal("未达阈值应放行")
	}
	b.Report(false) // 连续失败 2 次 → 打开

	ra, ok := b.Allow()
	if ok {
		t.Fatal("open 状态应拒绝")
	}
	if ra <= 0 || ra > 100*time.Millisecond {
		t.Fatalf("拒绝时应给出剩余冷却提示, got %v", ra)
	}

	time.Sleep(150 * time.Millisecond) // 冷却结束
	if _, ok := b.Allow(); !ok {
		t.Fatal("冷却后应放行唯一探测")
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("探测在途期间应拒绝并发请求")
	}

	b.Report(false) // 探测失败 → 重新隔离
	if _, ok := b.Allow(); ok {
		t.Fatal("探测失败后应重新打开")
	}

	time.Sleep(150 * time.Millisecond)
	if _, ok := b.Allow(); !ok {
		t.Fatal("再次冷却后应放行探测")
	}
	b.Report(true) // 探测成功 → 恢复
	st, failures, _, _ := b.Snapshot()
	if st != StateClosed || failures != 0 {
		t.Fatalf("探测成功后应恢复 closed, got %v failures=%d", st, failures)
	}
	if _, ok := b.Allow(); !ok {
		t.Fatal("恢复后应正常放行")
	}
}

func TestRegistryReclamation(t *testing.T) {
	reg := NewRegistry(
		BreakerSettings{FailureThreshold: 2, Cooldown: Duration(time.Second)},
		RegistrySettings{MaxDynamicTargets: 3, IdleTTL: Duration(60 * time.Millisecond), SweepInterval: Duration(15 * time.Millisecond)},
	)
	t.Cleanup(reg.Close)

	// LRU 上限：创建 5 个动态目标，最多保留 3 个。
	for _, k := range []string{"d1", "d2", "d3", "d4", "d5"} {
		reg.Get(k, false)
	}
	if n := reg.Len(); n != 3 {
		t.Fatalf("动态目标应被 LRU 限制为 3, got %d", n)
	}
	// 最早创建的应被淘汰。
	for _, old := range []string{"d1", "d2"} {
		found := false
		for _, s := range reg.Snapshots() {
			if s.Key == old {
				found = true
			}
		}
		if found {
			t.Fatalf("最久未使用的 %s 应被淘汰", old)
		}
	}

	// 空闲 TTL：静态目标不回收，动态目标到期回收。
	reg.Get("static1", true)
	time.Sleep(150 * time.Millisecond) // 超过 IdleTTL，等待扫描协程运行
	snaps := reg.Snapshots()
	for _, s := range snaps {
		if !s.Static {
			t.Fatalf("空闲动态目标 %s 应被 TTL 回收", s.Key)
		}
	}
	found := false
	for _, s := range snaps {
		if s.Key == "static1" {
			found = true
		}
	}
	if !found {
		t.Fatal("静态目标不应被回收")
	}
}

func TestRegistrySkipsInflight(t *testing.T) {
	reg := NewRegistry(
		BreakerSettings{FailureThreshold: 2, Cooldown: Duration(time.Second)},
		RegistrySettings{MaxDynamicTargets: 10, IdleTTL: Duration(40 * time.Millisecond), SweepInterval: Duration(15 * time.Millisecond)},
	)
	t.Cleanup(reg.Close)

	ts := reg.Get("busy", false)
	ts.inflight.Add(1) // 模拟在途请求
	time.Sleep(120 * time.Millisecond)
	if find := reg.Get("busy", false); find != ts {
		t.Fatal("在途目标不应被回收")
	}
	ts.inflight.Add(-1)
	time.Sleep(120 * time.Millisecond)
	for _, s := range reg.Snapshots() {
		if s.Key == "busy" {
			t.Fatal("空闲后应被回收")
		}
	}
}
