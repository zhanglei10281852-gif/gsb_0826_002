package config

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Listen                  string         `yaml:"listen"`
	StateFile               string         `yaml:"state_file"`
	GracefulShutdownTimeout time.Duration  `yaml:"graceful_shutdown_timeout"`
	UpstreamTimeout         time.Duration  `yaml:"upstream_timeout"`
	MaxIdleConnsPerHost     int            `yaml:"max_idle_conns_per_host"`
	CircuitBreaker          BreakerConfig  `yaml:"circuit_breaker"`
	Routes                  []RouteConfig  `yaml:"routes"`
	Logging                 LoggingConfig  `yaml:"logging"`
}

type BreakerConfig struct {
	FailureThreshold int           `yaml:"failure_threshold"`
	Cooldown         time.Duration `yaml:"cooldown"`
	HalfOpenMaxProbes int          `yaml:"half_open_max_probes"`
	IdleTTL          time.Duration `yaml:"idle_ttl"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type RouteConfig struct {
	Name       string `yaml:"name"`
	Host       string `yaml:"host"`
	PathPrefix string `yaml:"path_prefix"`
	Upstream   string `yaml:"upstream"`
	Dynamic    bool   `yaml:"dynamic"`
	StripPath  string `yaml:"strip_path"`
}

func (r RouteConfig) IsWebSocket() bool {
	return strings.HasPrefix(r.Upstream, "ws://") || strings.HasPrefix(r.Upstream, "wss://")
}

func Default() *Config {
	return &Config{
		Listen:                  ":8080",
		StateFile:               "./athena_state.json",
		GracefulShutdownTimeout: 30 * time.Second,
		UpstreamTimeout:         60 * time.Second,
		MaxIdleConnsPerHost:     32,
		CircuitBreaker: BreakerConfig{
			FailureThreshold: 5,
			Cooldown:         30 * time.Second,
			HalfOpenMaxProbes: 1,
			IdleTTL:          10 * time.Minute,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "text",
		},
	}
}

func Load(path string) (*Config, error) {
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen address is required")
	}
	if c.CircuitBreaker.FailureThreshold < 1 {
		return fmt.Errorf("failure_threshold must be >= 1")
	}
	if c.CircuitBreaker.Cooldown <= 0 {
		return fmt.Errorf("cooldown must be > 0")
	}
	if c.CircuitBreaker.HalfOpenMaxProbes < 1 {
		return fmt.Errorf("half_open_max_probes must be >= 1")
	}
	if c.CircuitBreaker.IdleTTL <= 0 {
		return fmt.Errorf("idle_ttl must be > 0")
	}
	names := map[string]bool{}
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Name == "" {
			return fmt.Errorf("route %d: name is required", i)
		}
		if names[r.Name] {
			return fmt.Errorf("route %q: duplicate name", r.Name)
		}
		names[r.Name] = true
		if r.PathPrefix == "" {
			r.PathPrefix = "/"
		}
		if !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("route %q: path_prefix must start with /", r.Name)
		}
		if !r.Dynamic {
			if r.Upstream == "" {
				return fmt.Errorf("route %q: upstream is required for non-dynamic route", r.Name)
			}
			u, err := url.Parse(r.Upstream)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ws" && u.Scheme != "wss") {
				return fmt.Errorf("route %q: invalid upstream %q", r.Name, r.Upstream)
			}
		}
	}
	return nil
}
