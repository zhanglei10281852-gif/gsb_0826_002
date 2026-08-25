package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"athena/internal/circuit"
	"athena/internal/config"
	"athena/internal/obs"
	"athena/internal/proxy"
	"athena/internal/resolver"
)

type Server struct {
	cfg        *config.Config
	logger     *obs.Logger
	resolver   *resolver.Composite
	registry   *circuit.Registry
	httpProxy  *proxy.HTTPProxy
	wsProxy    *proxy.WSProxy
	httpServer *http.Server

	stats   *obs.Stats
	stopping atomic.Bool
}

func New(cfg *config.Config, logger *obs.Logger) (*Server, error) {
	reg := circuit.NewRegistry(circuit.BreakerConfig{
		FailureThreshold:  cfg.CircuitBreaker.FailureThreshold,
		Cooldown:          cfg.CircuitBreaker.Cooldown,
		HalfOpenMaxProbes: cfg.CircuitBreaker.HalfOpenMaxProbes,
	}, time.Now)

	if err := reg.Load(cfg.StateFile); err != nil {
		logger.Warn("failed to load persisted circuit state", "err", err)
	}

	comp, err := resolver.NewComposite(cfg.Routes)
	if err != nil {
		return nil, err
	}

	hp := proxy.NewHTTPProxy(proxy.HTTPProxyConfig{
		Registry:        reg,
		Timeout:         cfg.UpstreamTimeout,
		MaxIdleConns:    cfg.MaxIdleConnsPerHost,
		IdleConnTimeout: 90 * time.Second,
	})
	wp := proxy.NewWSProxy(proxy.WSProxyConfig{
		Registry:         reg,
		HandshakeTimeout: 10 * time.Second,
	})

	stats := &obs.Stats{StartTime: time.Now()}

	s := &Server{
		cfg:       cfg,
		logger:    logger,
		resolver:  comp,
		registry:  reg,
		httpProxy: hp,
		wsProxy:   wp,
		stats:     stats,
	}

	mux := http.NewServeMux()
	status := obs.NewStatusServer(reg, stats, logger)
	mux.Handle("/status", status)
	mux.Handle("/metrics", status)
	mux.Handle("/healthz", status)
	mux.HandleFunc("/", s.handleProxy)

	s.httpServer = &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext: func(l net.Listener) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			_ = cancel
			return ctx
		},
	}
	return s, nil
}

func (s *Server) handleProxy(w http.ResponseWriter, req *http.Request) {
	atomic.AddInt64(&s.stats.RequestsTotal, 1)
	atomic.AddInt64(&s.stats.RequestsActive, 1)
	defer atomic.AddInt64(&s.stats.RequestsActive, -1)

	if s.stopping.Load() {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"server is shutting down"}`))
		return
	}

	resolved, err := s.resolver.Resolve(req)
	if err != nil {
		s.logger.Warn("resolve failed", "err", err, "path", req.URL.Path)
		atomic.AddInt64(&s.stats.Responses4xx, 1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"` + obsEscape(err.Error()) + `"}`))
		return
	}
	if resolved == nil {
		atomic.AddInt64(&s.stats.Responses4xx, 1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"no route matched"}`))
		return
	}

	target := resolved.Target
	rewritten := resolved.Rewritten

	rec := &statusRecorder{ResponseWriter: w, statusCode: 200}

	start := time.Now()
	if target.IsWS && proxy.IsWebSocketRequest(rewritten) {
		err = s.wsProxy.ServeHTTP(rec, rewritten, target.Upstream)
		if err != nil {
			s.logger.Warn("ws proxy error", "route", target.RouteName, "target", target.BreakerKey, "err", err)
		}
	} else {
		s.httpProxy.ServeHTTP(rec, rewritten, target.Upstream)
	}
	dur := time.Since(start)

	class := rec.statusCode / 100
	switch class {
	case 2:
		atomic.AddInt64(&s.stats.Responses2xx, 1)
	case 4:
		atomic.AddInt64(&s.stats.Responses4xx, 1)
	case 5:
		atomic.AddInt64(&s.stats.Responses5xx, 1)
	}
	if rec.statusCode == http.StatusServiceUnavailable {
		atomic.AddInt64(&s.stats.CircuitRejects, 1)
	}

	s.logger.Debug("proxied",
		"method", rewritten.Method,
		"path", rewritten.URL.Path,
		"target", target.BreakerKey,
		"status", rec.statusCode,
		"duration_ms", dur.Milliseconds(),
	)
}

func (s *Server) ListenAndServe() error {
	reapInterval := s.cfg.CircuitBreaker.IdleTTL / 4
	if reapInterval < 100*time.Millisecond {
		reapInterval = 100 * time.Millisecond
	}
	if reapInterval > 60*time.Second {
		reapInterval = 60 * time.Second
	}
	stopReaper := s.registry.StartReaper(reapInterval, s.cfg.CircuitBreaker.IdleTTL)
	defer close(stopReaper)

	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	s.logger.Info("athena listening", "addr", ln.Addr().String())

	err = s.httpServer.Serve(ln)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.stopping.Store(true)
	s.logger.Info("shutting down gracefully...")

	shutdownCtx, cancel := context.WithTimeout(ctx, s.cfg.GracefulShutdownTimeout)
	defer cancel()

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
			s.logger.Warn("http shutdown error", "err", err)
		}
	}()

	select {
	case <-done:
	case <-shutdownCtx.Done():
		s.logger.Warn("shutdown timeout, forcing close")
		_ = s.httpServer.Close()
		<-done
	}

	if err := s.registry.Save(s.cfg.StateFile); err != nil {
		s.logger.Warn("failed to persist circuit state", "err", err)
	}
	wg.Wait()
	s.logger.Info("shutdown complete")
	return nil
}

func (s *Server) WaitForSignal() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	s.logger.Info("received signal", "signal", sig.String())
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.GracefulShutdownTimeout+5*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		s.logger.Error("shutdown error", "err", err)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	r.statusCode = code
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := r.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("underlying ResponseWriter does not implement Hijacker")
}

func obsEscape(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"', '\\':
			out = append(out, '\\', c)
		case '\n', '\r':
			out = append(out, ' ')
		default:
			out = append(out, c)
		}
	}
	return string(out)
}
