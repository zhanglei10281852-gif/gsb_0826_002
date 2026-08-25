package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Proxy 是反向代理核心：路由匹配、目标选择、熔断、重试与流式转发。
type Proxy struct {
	cfg       *Config
	router    *Router
	reg       *Registry
	transport *http.Transport
	tracker   *connTracker
	startedAt time.Time
}

func NewProxy(cfg *Config) *Proxy {
	transport := &http.Transport{
		Proxy: nil, // 不使用环境代理，避免把上游请求发出本机
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ResponseHeaderTimeout: cfg.UpstreamTimeout.Std(),
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
	}
	return &Proxy{
		cfg:       cfg,
		router:    NewRouter(cfg),
		reg:       NewRegistry(cfg.Breaker, cfg.Registry),
		transport: transport,
		tracker:   newConnTracker(),
		startedAt: time.Now(),
	}
}

// Registry 暴露给状态接口与测试。
func (p *Proxy) Registry() *Registry { return p.reg }

// ConnTracker 暴露给服务器装配（ConnState 回调与停机清理）。
func (p *Proxy) ConnTracker() *connTracker { return p.tracker }

// Close 释放代理持有的后台资源（回收协程、空闲连接）。
func (p *Proxy) Close() {
	p.reg.Close()
	p.transport.CloseIdleConnections()
}

// replayable 判断请求是否可安全自动重试：
// 仅幂等方法且不带请求体（服务端收到的请求 GetBody 为空，
// 携带体的请求无法保证不重复发送请求体，一律不重试）。
func replayable(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
	default:
		return false
	}
	return r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0
}

// clientGone 判断调用方是否已取消/断开（此时错误不应计入上游故障）。
func clientGone(r *http.Request) bool {
	return errors.Is(r.Context().Err(), context.Canceled)
}

type errorBody struct {
	Error       string  `json:"error"`
	Detail      string  `json:"detail,omitempty"`
	RetryAfterS float64 `json:"retry_after_seconds,omitempty"`
}

func writeErr(w http.ResponseWriter, status int, code, detail string, retryAfter time.Duration) {
	if retryAfter > 0 {
		w.Header().Set("Retry-After", fmt.Sprintf("%.0f", retryAfter.Seconds()+0.5))
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := errorBody{Error: code, Detail: detail}
	if retryAfter > 0 {
		enc.RetryAfterS = retryAfter.Seconds()
	}
	_ = json.NewEncoder(w).Encode(enc)
}

func rewritePath(r *http.Request, rc RouteConfig) string {
	p := r.URL.Path
	if rc.StripPrefix {
		p = strings.TrimPrefix(p, rc.PathPrefix)
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
	}
	return p
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rt := p.router.Match(r)
	if rt == nil {
		writeErr(w, http.StatusNotFound, "no_route", "没有匹配的路由", 0)
		return
	}

	static := rt.cfg.Dynamic == nil
	var candidates []string
	var dyn *resolvedTarget
	if static {
		candidates = rt.nextStatic()
	} else {
		t, err := rt.resolveDynamic(r)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "bad_dynamic_target", err.Error(), 0)
			return
		}
		dyn = t
		candidates = []string{t.Key}
	}

	maxAttempts := p.cfg.Retry.MaxAttempts
	if maxAttempts > len(candidates) {
		maxAttempts = len(candidates)
	}

	tried := make(map[string]bool, len(candidates))
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		// 选择一个未被本次请求试过、且熔断器放行的目标。
		var chosen *TargetState
		var bestRA time.Duration
		rejectedAny := false
		for _, key := range candidates {
			if tried[key] {
				continue
			}
			ts := p.reg.Get(key, static)
			if ra, ok := ts.breaker.Allow(); ok {
				chosen = ts
				break
			} else {
				rejectedAny = true
				if bestRA == 0 || ra < bestRA {
					bestRA = ra
				}
			}
		}
		if chosen == nil {
			if lastErr == nil && rejectedAny {
				// 全部目标处于熔断隔离：快速失败并给出可观察的重试提示。
				if bestRA <= 0 {
					bestRA = time.Second
				}
				writeErr(w, http.StatusServiceUnavailable, "upstream_circuit_open",
					"目标熔断隔离中，请按 Retry-After 提示重试", bestRA)
			} else if lastErr == nil {
				writeErr(w, http.StatusServiceUnavailable, "no_available_target", "无可用目标", 0)
			} else {
				writeErr(w, http.StatusBadGateway, "bad_gateway", lastErr.Error(), 0)
			}
			return
		}
		tried[chosen.Key] = true

		upstream := chosen.Key
		newPath := ""
		if static {
			newPath = rewritePath(r, rt.cfg)
		} else {
			upstream = dyn.Upstream
			newPath = dyn.NewPath
		}

		chosen.inflight.Add(1)
		chosen.markUsed()
		chosen.totalRequests.Add(1)
		err := p.proxyOnce(w, r, upstream, newPath, chosen)
		chosen.inflight.Add(-1)

		if err == nil {
			return // 响应已开始（或正常完成），协议语义已移交，绝不重试
		}
		if clientGone(r) {
			return // 调用方取消：非上游故障，不计数、不重试
		}
		// 传输层失败且响应尚未开始：计入目标故障。
		chosen.recordFailure(err)
		chosen.breaker.Report(false)
		lastErr = err

		if attempt+1 >= maxAttempts || !replayable(r) {
			writeErr(w, http.StatusBadGateway, "bad_gateway", err.Error(), 0)
			return
		}
		// 可安全重放：换下一个目标重试。
	}
}

// proxyOnce 执行单次转发。请求体与响应体均流式传输（FlushInterval=-1，
// 不整体缓冲），WebSocket 等 Upgrade 协议由 ReverseProxy 原生透传。
// 返回 err 非空时表示响应尚未开始（可安全重试的边界）。
func (p *Proxy) proxyOnce(w http.ResponseWriter, r *http.Request, upstream, newPath string, ts *TargetState) error {
	u, err := url.Parse(upstream)
	if err != nil {
		return err
	}
	var transportErr error
	reported := false
	rp := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = u.Scheme
			req.URL.Host = u.Host
			req.URL.Path = newPath
			req.URL.RawPath = ""
			req.Host = u.Host
		},
		Transport:     p.transport,
		FlushInterval: -1, // 立即冲刷，保持流式语义（SSE/WebSocket/大文件）
		ModifyResponse: func(resp *http.Response) error {
			// 已拿到上游响应头：目标视为可用，协议阶段开始，此后不再重试。
			if !reported {
				reported = true
				ts.breaker.Report(true)
			}
			return nil
		},
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, e error) {
			// 响应尚未开始。仅记录错误，由外层决定是否重试或返回 502。
			transportErr = e
		},
	}
	rp.ServeHTTP(w, r)
	if transportErr != nil {
		return transportErr
	}
	if !reported {
		// Upgrade（101）等路径可能不经过 ModifyResponse，无错误即视为成功。
		ts.breaker.Report(true)
	}
	return nil
}

// connTracker 追踪被劫持的连接（WebSocket 等）。
// http.Server.Shutdown 不会等待/关闭被劫持连接，停机时需显式关闭以释放资源。
type connTracker struct {
	mu       sync.Mutex
	hijacked map[net.Conn]struct{}
}

func newConnTracker() *connTracker {
	return &connTracker{hijacked: make(map[net.Conn]struct{})}
}

func (t *connTracker) ConnState(c net.Conn, s http.ConnState) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch s {
	case http.StateHijacked:
		t.hijacked[c] = struct{}{}
	case http.StateClosed:
		delete(t.hijacked, c)
	}
}

// CloseHijacked 关闭所有仍处于劫持状态的连接（优雅停机末尾调用）。
func (t *connTracker) CloseHijacked() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for c := range t.hijacked {
		_ = c.Close()
		delete(t.hijacked, c)
	}
}

// HijackedCount 返回当前被劫持连接数（观测与测试用）。
func (t *connTracker) HijackedCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.hijacked)
}
