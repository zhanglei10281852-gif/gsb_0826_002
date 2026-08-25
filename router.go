package main

import (
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
)

// Route 是编译后的路由规则。
type Route struct {
	cfg    RouteConfig
	rr     atomic.Uint64 // 静态上游轮询游标
	static []string      // 规范化后的静态目标 key 列表
}

// match 判断请求是否命中该路由，返回匹配特异度（越大越优先）。
func (rt *Route) match(r *http.Request) (specificity int, ok bool) {
	if !strings.HasPrefix(r.URL.Path, rt.cfg.PathPrefix) {
		return 0, false
	}
	specificity = len(rt.cfg.PathPrefix)
	if len(rt.cfg.Hosts) > 0 {
		reqHost := hostWithoutPort(r.Host)
		hostHit := false
		for _, h := range rt.cfg.Hosts {
			if h == "*" {
				hostHit = true // 通配主机匹配，但不增加特异度
			} else if strings.EqualFold(h, reqHost) {
				hostHit = true
				specificity += 1 << 20 // 精确主机匹配显著优先
			}
		}
		if !hostHit {
			return 0, false
		}
	}
	return specificity, true
}

// resolvedTarget 是一次请求解析出的具体转发目标。
type resolvedTarget struct {
	Key      string // 目标标识（scheme://host），用于熔断与状态隔离
	Upstream string // 实际转发地址
	NewPath  string // 重写后的路径
}

// Router 按主机与路径前缀匹配路由，并解析具体目标。
type Router struct {
	routes []*Route
}

func NewRouter(cfg *Config) *Router {
	r := &Router{}
	for i := range cfg.Routes {
		rc := cfg.Routes[i]
		rt := &Route{cfg: rc}
		if rc.Dynamic == nil {
			for _, u := range rc.Upstreams {
				rt.static = append(rt.static, strings.TrimSuffix(u, "/"))
			}
		}
		r.routes = append(r.routes, rt)
	}
	return r
}

// Match 返回命中的路由（特异度最高者）。
func (r *Router) Match(req *http.Request) *Route {
	var best *Route
	bestSpec := -1
	for _, rt := range r.routes {
		if spec, ok := rt.match(req); ok && spec > bestSpec {
			best, bestSpec = rt, spec
		}
	}
	return best
}

// nextStatic 轮询返回静态上游 key 序列（从游标位置开始的一轮顺序）。
func (rt *Route) nextStatic() []string {
	n := uint64(len(rt.static))
	start := rt.rr.Add(1) - 1
	out := make([]string, 0, n)
	for i := uint64(0); i < n; i++ {
		out = append(out, rt.static[(start+i)%n])
	}
	return out
}

// resolveDynamic 在运行时从请求路径解析具体目标：
// {path_prefix}<host[:port]>/<rest> → scheme://host[:port]。
func (rt *Route) resolveDynamic(r *http.Request) (*resolvedTarget, error) {
	rest := strings.TrimPrefix(r.URL.Path, rt.cfg.PathPrefix)
	hostPort, _, _ := strings.Cut(rest, "/")
	if hostPort == "" {
		return nil, fmt.Errorf("动态路由 %q 缺少目标段，期望 %s<host[:port]>/<path>", rt.cfg.Name, rt.cfg.PathPrefix)
	}
	host, port, err := parseHostPort(hostPort)
	if err != nil || host == "" || port < 1 || port > 65535 {
		return nil, fmt.Errorf("非法目标 %q", hostPort)
	}
	if rt.cfg.Dynamic.LoopbackOnly {
		ip := net.ParseIP(host)
		if ip == nil {
			if !strings.EqualFold(host, "localhost") {
				return nil, fmt.Errorf("目标 %q 被拒绝：仅允许回环地址", host)
			}
		} else if !ip.IsLoopback() {
			return nil, fmt.Errorf("目标 %q 被拒绝：仅允许回环地址", host)
		}
	}
	scheme := rt.cfg.Dynamic.Schemes[0]
	if port == 443 && contains(rt.cfg.Dynamic.Schemes, "https") {
		scheme = "https"
	}
	key := fmt.Sprintf("%s://%s:%d", scheme, host, port)
	_, rest2, _ := strings.Cut(rest, "/")
	newPath := "/" + rest2
	return &resolvedTarget{Key: key, Upstream: key, NewPath: newPath}, nil
}

func contains(ss []string, v string) bool {
	for _, s := range ss {
		if s == v {
			return true
		}
	}
	return false
}
