package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"athena/internal/circuit"
)

var (
	ErrCircuitOpen = errors.New("athena: upstream circuit is open")
	ErrUpstreamTimeout = errors.New("athena: upstream timeout")
)

type breakerRoundTripper struct {
	base        http.RoundTripper
	registry    *circuit.Registry
	keyFor      func(*http.Request) string
	maxAttempts int
	backoff     func(attempt int) time.Duration
}

func newBreakerRoundTripper(base http.RoundTripper, reg *circuit.Registry, keyFor func(*http.Request) string) *breakerRoundTripper {
	return &breakerRoundTripper{
		base:        base,
		registry:    reg,
		keyFor:      keyFor,
		maxAttempts: 3,
		backoff: func(attempt int) time.Duration {
			return time.Duration(attempt*50) * time.Millisecond
		},
	}
}

func (t *breakerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	key := t.keyFor(req)
	br := t.registry.Get(key)

	attempts := 1
	if isRetriable(req) {
		attempts = t.maxAttempts
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if req.GetBody != nil {
				body, err := req.GetBody()
				if err != nil {
					return nil, fmt.Errorf("replay body: %w", err)
				}
				req.Body = body
			}
			select {
			case <-req.Context().Done():
				return nil, req.Context().Err()
			case <-time.After(t.backoff(attempt)):
			}
		}

		decision, report := br.Allow()
		if decision == circuit.DecisionReject {
			return nil, ErrCircuitOpen
		}

		resp, err := t.base.RoundTrip(req)
		if err == nil {
			if resp.StatusCode >= 500 {
				report(false)
				return resp, nil
			}
			report(true)
			return resp, nil
		}

		report(false)
		lastErr = classifyErr(err)

		if !isRetriable(req) || !isRetryableNetErr(err) || attempt+1 >= attempts {
			return nil, lastErr
		}
	}
	return nil, lastErr
}

func isRetriable(req *http.Request) bool {
	if req.Body != nil && req.GetBody == nil {
		return false
	}
	switch strings.ToUpper(req.Method) {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return true
	default:
		return false
	}
}

func isRetryableNetErr(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout() || isConnReset(netErr)
	}
	return isConnReset(err)
}

func isConnReset(err error) bool {
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "forcibly closed") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "connection refused")
}

func classifyErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrUpstreamTimeout, err)
	}
	return err
}

type HTTPProxy struct {
	inner    *httputil.ReverseProxy
	registry *circuit.Registry
}

type HTTPProxyConfig struct {
	Registry          *circuit.Registry
	KeyFor            func(*http.Request) string
	Timeout           time.Duration
	MaxIdleConns      int
	IdleConnTimeout   time.Duration
}

func NewHTTPProxy(cfg HTTPProxyConfig) *HTTPProxy {
	if cfg.KeyFor == nil {
		cfg.KeyFor = func(r *http.Request) string { return r.URL.Scheme + "://" + r.URL.Host }
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConns,
		IdleConnTimeout:       cfg.IdleConnTimeout,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: cfg.Timeout,
		ForceAttemptHTTP2:     true,
	}
	rt := newBreakerRoundTripper(transport, cfg.Registry, cfg.KeyFor)

	rp := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = targetScheme(req)
		},
		FlushInterval: -1,
		BufferPool:    nil,
		Transport:     rt,
		ErrorHandler:  defaultErrorHandler,
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Set("X-Athena-Upstream", resp.Request.URL.Host)
			return nil
		},
	}
	return &HTTPProxy{inner: rp, registry: cfg.Registry}
}

func targetScheme(req *http.Request) string {
	if req.URL.Scheme != "" {
		return req.URL.Scheme
	}
	return "http"
}

func (p *HTTPProxy) ServeHTTP(w http.ResponseWriter, req *http.Request, target *url.URL) {
	req = req.Clone(req.Context())
	req.URL.Scheme = target.Scheme
	req.URL.Host = target.Host
	req.Host = target.Host

	if req.Header.Get("X-Forwarded-For") == "" {
		if clientIP, _, err := net.SplitHostPort(req.RemoteAddr); err == nil {
			req.Header.Set("X-Forwarded-For", clientIP)
		}
	}
	req.Header.Set("X-Forwarded-Proto", schemeFromRequest(req))
	req.Header.Set("X-Forwarded-Host", req.Host)

	p.inner.ServeHTTP(w, req)
}

func defaultErrorHandler(w http.ResponseWriter, req *http.Request, err error) {
	if errors.Is(err, ErrCircuitOpen) {
		retryAfter := 5
		w.Header().Set("Retry-After", fmt.Sprintf("%d", retryAfter))
		w.Header().Set("X-Athena-Circuit", "open")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"upstream circuit open","retry_after_seconds":5}`)
		return
	}
	if errors.Is(err, ErrUpstreamTimeout) {
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = io.WriteString(w, `{"error":"upstream timeout"}`)
		return
	}
	if errors.Is(err, context.Canceled) {
		w.WriteHeader(499)
		return
	}
	w.WriteHeader(http.StatusBadGateway)
	_, _ = io.WriteString(w, `{"error":"bad gateway: `+escapeJSON(err.Error())+`"}`)
}

func escapeJSON(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	return s
}

func schemeFromRequest(req *http.Request) string {
	if req.TLS != nil {
		return "https"
	}
	if xfpH := req.Header.Get("X-Forwarded-Proto"); xfpH != "" {
		return xfpH
	}
	return "http"
}

type inFlightKey struct{}

func WithInFlightCounter(ctx context.Context, counter *int64) context.Context {
	return context.WithValue(ctx, inFlightKey{}, counter)
}

func IncInFlight(ctx context.Context) {
	if v, ok := ctx.Value(inFlightKey{}).(*int64); ok {
		atomic.AddInt64(v, 1)
	}
}

func DecInFlight(ctx context.Context) {
	if v, ok := ctx.Value(inFlightKey{}).(*int64); ok {
		atomic.AddInt64(v, -1)
	}
}
