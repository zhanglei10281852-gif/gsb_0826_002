package main

import (
	"encoding/json"
	"net/http"
	"time"
)

// StatusPath 是内置状态观测路径（StatusAddr 为空时挂到代理端口上）。
const StatusPath = "/__proxy/status"

// RouteInfo 是状态输出中的路由描述。
type RouteInfo struct {
	Name       string   `json:"name"`
	Hosts      []string `json:"hosts,omitempty"`
	PathPrefix string   `json:"path_prefix"`
	Upstreams  []string `json:"upstreams,omitempty"`
	Dynamic    bool     `json:"dynamic"`
}

// StatusSnapshot 是状态观测接口的完整输出。
type StatusSnapshot struct {
	UptimeSeconds  float64          `json:"uptime_seconds"`
	HijackedConns  int              `json:"hijacked_conns"`
	Breaker        BreakerSettings  `json:"breaker"`
	Routes         []RouteInfo      `json:"routes"`
	Targets        []TargetSnapshot `json:"targets"`
}

// StatusHandler 返回代理运行状态（各目标熔断状态、统计、在途数、重试提示）。
func (p *Proxy) StatusHandler(w http.ResponseWriter, r *http.Request) {
	routes := make([]RouteInfo, 0, len(p.cfg.Routes))
	for _, rc := range p.cfg.Routes {
		routes = append(routes, RouteInfo{
			Name:       rc.Name,
			Hosts:      rc.Hosts,
			PathPrefix: rc.PathPrefix,
			Upstreams:  rc.Upstreams,
			Dynamic:    rc.Dynamic != nil,
		})
	}
	snap := StatusSnapshot{
		UptimeSeconds: time.Since(p.startedAt).Seconds(),
		HijackedConns: p.tracker.HijackedCount(),
		Breaker:       p.cfg.Breaker,
		Routes:        routes,
		Targets:       p.reg.Snapshots(),
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(snap)
}
