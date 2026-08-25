package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Duration 支持从 JSON 字符串（如 "5s"）或数字（纳秒）解析时间间隔。
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch t := v.(type) {
	case string:
		dur, err := time.ParseDuration(t)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", t, err)
		}
		*d = Duration(dur)
		return nil
	case float64:
		*d = Duration(time.Duration(t))
		return nil
	default:
		return fmt.Errorf("invalid duration type %T", v)
	}
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d Duration) Std() time.Duration { return time.Duration(d) }

// BreakerSettings 熔断器参数。
type BreakerSettings struct {
	// FailureThreshold 连续失败达到该次数后熔断（进入隔离）。
	FailureThreshold int `json:"failure_threshold"`
	// Cooldown 熔断隔离时长，冷却结束后进入半开。
	Cooldown Duration `json:"cooldown"`
}

// RetrySettings 自动重试参数。只会对“尚未开始返回且可安全重放”的请求生效。
type RetrySettings struct {
	// MaxAttempts 单请求最大总尝试次数（含首次），按可用目标数封顶。
	MaxAttempts int `json:"max_attempts"`
}

// RegistrySettings 动态目标状态回收参数。
type RegistrySettings struct {
	// MaxDynamicTargets 动态目标状态的最大数量（LRU 上限）。
	MaxDynamicTargets int `json:"max_dynamic_targets"`
	// IdleTTL 动态目标空闲超过该时长后被回收。
	IdleTTL Duration `json:"idle_ttl"`
	// SweepInterval 回收扫描周期。
	SweepInterval Duration `json:"sweep_interval"`
}

// DynamicSettings 运行时动态目标解析规则。
// 形如 {path_prefix}<host:port>/<rest> 的请求会在运行时解析出目标。
type DynamicSettings struct {
	// Schemes 允许的协议（默认 ["http"]）。
	Schemes []string `json:"schemes"`
	// LoopbackOnly 仅允许解析到本机回环地址，防止代理被滥用为开放代理。
	LoopbackOnly bool `json:"loopback_only"`
}

// RouteConfig 一条路由：按主机与路径前缀匹配，转发到静态上游列表或动态解析目标。
type RouteConfig struct {
	Name       string   `json:"name"`
	Hosts      []string `json:"hosts"` // 匹配 Host 头（不含端口）；"*" 或空表示任意主机
	PathPrefix string   `json:"path_prefix"`
	// StripPrefix 转发前去掉路径前缀。
	StripPrefix bool `json:"strip_prefix"`
	// Upstreams 静态上游列表，例如 ["http://127.0.0.1:9001"]。
	Upstreams []string `json:"upstreams"`
	// Dynamic 非空时启用运行时动态目标解析（与 Upstreams 互斥）。
	Dynamic *DynamicSettings `json:"dynamic"`
}

// Config 服务顶层配置。
type Config struct {
	// ListenAddr 代理监听地址。
	ListenAddr string `json:"listen_addr"`
	// StatusAddr 状态观测接口监听地址；为空则复用 ListenAddr 上的 /__proxy/status 路径。
	StatusAddr string `json:"status_addr"`
	// ShutdownTimeout 优雅停机等待在途请求完成的最长时间。
	ShutdownTimeout Duration `json:"shutdown_timeout"`
	// UpstreamTimeout 等待上游响应头的最长时间。
	UpstreamTimeout Duration `json:"upstream_timeout"`

	Breaker  BreakerSettings  `json:"breaker"`
	Retry    RetrySettings    `json:"retry"`
	Registry RegistrySettings `json:"registry"`

	Routes []RouteConfig `json:"routes"`
}

func setDefaults(cfg *Config) {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":8080"
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = Duration(10 * time.Second)
	}
	if cfg.UpstreamTimeout == 0 {
		cfg.UpstreamTimeout = Duration(30 * time.Second)
	}
	if cfg.Breaker.FailureThreshold <= 0 {
		cfg.Breaker.FailureThreshold = 3
	}
	if cfg.Breaker.Cooldown == 0 {
		cfg.Breaker.Cooldown = Duration(5 * time.Second)
	}
	if cfg.Retry.MaxAttempts <= 0 {
		cfg.Retry.MaxAttempts = 2
	}
	if cfg.Registry.MaxDynamicTargets <= 0 {
		cfg.Registry.MaxDynamicTargets = 1024
	}
	if cfg.Registry.IdleTTL == 0 {
		cfg.Registry.IdleTTL = Duration(10 * time.Minute)
	}
	if cfg.Registry.SweepInterval == 0 {
		cfg.Registry.SweepInterval = Duration(30 * time.Second)
	}
}

func validateRoute(r *RouteConfig) error {
	if r.PathPrefix == "" || !strings.HasPrefix(r.PathPrefix, "/") {
		return fmt.Errorf("route %q: path_prefix 必须以 / 开头", r.Name)
	}
	if r.Dynamic != nil {
		if len(r.Upstreams) > 0 {
			return fmt.Errorf("route %q: upstreams 与 dynamic 互斥", r.Name)
		}
		if len(r.Dynamic.Schemes) == 0 {
			r.Dynamic.Schemes = []string{"http"}
		}
		for _, s := range r.Dynamic.Schemes {
			if s != "http" && s != "https" {
				return fmt.Errorf("route %q: dynamic 仅支持 http/https 协议", r.Name)
			}
		}
		return nil
	}
	if len(r.Upstreams) == 0 {
		return fmt.Errorf("route %q: 缺少 upstreams 或 dynamic", r.Name)
	}
	for _, u := range r.Upstreams {
		pu, err := url.Parse(u)
		if err != nil || pu.Scheme == "" || pu.Host == "" {
			return fmt.Errorf("route %q: 非法上游地址 %q", r.Name, u)
		}
		if pu.Scheme != "http" && pu.Scheme != "https" {
			return fmt.Errorf("route %q: 上游仅支持 http/https: %q", r.Name, u)
		}
	}
	return nil
}

// LoadConfig 从 JSON 文件加载配置并校验。配置存于文件，因此进程重启后可直接继续使用。
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置失败: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("解析配置失败: %w", err)
	}
	setDefaults(&cfg)
	if len(cfg.Routes) == 0 {
		return nil, fmt.Errorf("至少需要一条路由")
	}
	for i := range cfg.Routes {
		if err := validateRoute(&cfg.Routes[i]); err != nil {
			return nil, err
		}
	}
	return &cfg, nil
}

// hostWithoutPort 去掉 Host 头中的端口部分。
func hostWithoutPort(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	if strings.HasPrefix(host, "[") { // 无端口 IPv6 字面量
		if end := strings.Index(host, "]"); end >= 0 {
			return host[1:end]
		}
	}
	return host
}

// parseHostPort 解析 "host:port" 或裸 "host"（缺省 80 端口）。
func parseHostPort(s string) (host string, port int, err error) {
	if strings.Contains(s, ":") {
		var ps string
		host, ps, err = net.SplitHostPort(s)
		if err != nil {
			return "", 0, err
		}
		port, err = strconv.Atoi(ps)
		return host, port, err
	}
	return s, 80, nil
}
