package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"athena/internal/config"
	"athena/internal/obs"
	"athena/internal/server"

	"github.com/gorilla/websocket"
)

type testEnv struct {
	t        *testing.T
	cfg      *config.Config
	srv      *server.Server
	upstream *httptest.Server
	wsSrv    *httptest.Server
	addr     string
	client   *http.Client
	wsURL    string
	tmpDir   string
}

func setupTestEnv(t *testing.T, routes []config.RouteConfig, breaker config.BreakerConfig) *testEnv {
	t.Helper()
	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "state.json")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream", "ok")
		w.Header().Set("X-Received-Host", r.Host)
		if r.URL.Path == "/slow" {
			time.Sleep(500 * time.Millisecond)
		}
		if r.URL.Path == "/error" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, "internal error")
			return
		}
		if r.URL.Path == "/large" {
			w.Header().Set("Content-Type", "application/octet-stream")
			flusher, _ := w.(http.Flusher)
			for i := 0; i < 100; i++ {
				_, _ = w.Write(bytes.Repeat([]byte{byte('A' + i%26)}, 1024))
				if flusher != nil {
					flusher.Flush()
				}
			}
			return
		}
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "method=%s path=%s host=%s body_len=%d", r.Method, r.URL.Path, r.Host, len(body))
	}))

	wsUpgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			mt, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			_ = c.WriteMessage(mt, append([]byte("echo:"), msg...))
		}
	}))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()

	if routes == nil {
		routes = []config.RouteConfig{
			{Name: "api", PathPrefix: "/", Upstream: upstream.URL},
			{Name: "ws", PathPrefix: "/ws", Upstream: strings.Replace(wsSrv.URL, "http://", "ws://", 1)},
			{Name: "dynamic", PathPrefix: "/proxy/", Dynamic: true},
		}
	}
	if breaker.FailureThreshold == 0 {
		breaker = config.BreakerConfig{FailureThreshold: 3, Cooldown: 500 * time.Millisecond, HalfOpenMaxProbes: 1, IdleTTL: 200 * time.Millisecond}
	}

	cfg := &config.Config{
		Listen:                  addr,
		StateFile:               stateFile,
		GracefulShutdownTimeout: 5 * time.Second,
		UpstreamTimeout:         5 * time.Second,
		MaxIdleConnsPerHost:     10,
		CircuitBreaker:          breaker,
		Logging:                 config.LoggingConfig{Level: "error", Format: "text"},
		Routes:                  routes,
	}

	logger := obs.NewLogger("error", "text")
	srv, err := server.New(cfg, logger)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	go func() { _ = srv.ListenAndServe() }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c := &http.Client{Timeout: 500 * time.Millisecond}
		if resp, err := c.Get("http://" + addr + "/healthz"); err == nil {
			resp.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	return &testEnv{
		t:        t,
		cfg:      cfg,
		srv:      srv,
		upstream: upstream,
		wsSrv:    wsSrv,
		addr:     addr,
		client:   &http.Client{Timeout: 10 * time.Second},
		wsURL:    "ws://" + addr + "/ws",
		tmpDir:   tmp,
	}
}

func (e *testEnv) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = e.srv.Shutdown(ctx)
	e.upstream.Close()
	e.wsSrv.Close()
}

func TestHTTP_BasicProxy(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/hello")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if !strings.Contains(string(body), "path=/hello") {
		t.Fatalf("unexpected body: %s", body)
	}
}

func TestHTTP_PostBodyForwarded(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	payload := strings.Repeat("x", 5000)
	resp, err := env.client.Post("http://"+env.addr+"/submit", "text/plain", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "method=POST") || !strings.Contains(string(body), "body_len=5000") {
		t.Fatalf("unexpected: %s", body)
	}
}

func TestHTTP_StreamingLargeBody(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	start := time.Now()
	resp, err := env.client.Get("http://" + env.addr + "/large")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	buf := make([]byte, 1024)
	total := 0
	firstByte := time.Time{}
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if firstByte.IsZero() {
				firstByte = time.Now()
			}
			total += n
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	elapsedToFirstByte := firstByte.Sub(start)
	if elapsedToFirstByte > 1*time.Second {
		t.Fatalf("streaming not working: first byte took %v", elapsedToFirstByte)
	}
	if total != 100*1024 {
		t.Fatalf("expected 102400 bytes, got %d", total)
	}
}

func TestHTTP_5xxCountsCircuitFailure(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{
		FailureThreshold: 3, Cooldown: 500 * time.Millisecond, HalfOpenMaxProbes: 1, IdleTTL: 5 * time.Second,
	})
	defer env.close()

	for i := 0; i < 3; i++ {
		resp, err := env.client.Get("http://" + env.addr + "/error")
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		resp.Body.Close()
	}

	resp, err := env.client.Get("http://" + env.addr + "/error")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after circuit open, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header")
	}
	if resp.Header.Get("X-Athena-Circuit") != "open" {
		t.Fatal("expected X-Athena-Circuit header")
	}
}

func TestHTTP_CircuitRecovery(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{
		FailureThreshold: 2, Cooldown: 200 * time.Millisecond, HalfOpenMaxProbes: 1, IdleTTL: 5 * time.Second,
	})
	defer env.close()

	for i := 0; i < 2; i++ {
		resp, _ := env.client.Get("http://" + env.addr + "/error")
		resp.Body.Close()
	}
	resp, _ := env.client.Get("http://" + env.addr + "/error")
	if resp.StatusCode != 503 {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	time.Sleep(300 * time.Millisecond)

	resp, err := env.client.Get("http://" + env.addr + "/hello")
	if err != nil {
		t.Fatalf("get after recovery: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected recovery to 200, got %d", resp.StatusCode)
	}
}

func TestHTTP_TargetIsolation(t *testing.T) {
	goodUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "good")
	}))
	defer goodUpstream.Close()

	routes := []config.RouteConfig{
		{Name: "good", PathPrefix: "/good", Upstream: goodUpstream.URL},
		{Name: "bad", PathPrefix: "/bad", Upstream: "http://127.0.0.1:1"},
	}
	env := setupTestEnv(t, routes, config.BreakerConfig{
		FailureThreshold: 2, Cooldown: 5*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	for i := 0; i < 3; i++ {
		resp, err := env.client.Get("http://" + env.addr + "/bad")
		if err != nil {
			t.Fatalf("bad request %d: %v", i, err)
		}
		resp.Body.Close()
	}

	resp, err := env.client.Get("http://" + env.addr + "/good")
	if err != nil {
		t.Fatalf("good request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(body) != "good" {
		t.Fatalf("good target should be unaffected by bad target's circuit, status=%d body=%s", resp.StatusCode, body)
	}
}

func TestHTTP_RetryIdempotentGet(t *testing.T) {
	var attempts int64
	failingListener, _ := net.Listen("tcp", "127.0.0.1:0")
	failingAddr := failingListener.Addr().String()
	failingListener.Close()

	retryUpstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&attempts, 1)
		fmt.Fprint(w, "recovered")
	}))
	retryUpstream.Listener, _ = net.Listen("tcp", failingAddr)
	retryUpstream.Start()
	defer retryUpstream.Close()

	routes := []config.RouteConfig{
		{Name: "retry", PathPrefix: "/", Upstream: "http://" + failingAddr},
	}
	env := setupTestEnv(t, routes, config.BreakerConfig{
		FailureThreshold: 10, Cooldown: 5*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "recovered" {
		t.Fatalf("expected recovered after retry, got: %s", body)
	}
}

func TestHTTP_NoRetryForPost(t *testing.T) {
	var upstreamHits int64
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyListener{Listener: ln, allowed: 5}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&upstreamHits, 1)
	}))
	ts.Listener = flaky
	ts.Start()
	defer ts.Close()

	routes := []config.RouteConfig{
		{Name: "noretry", PathPrefix: "/", Upstream: "http://" + ln.Addr().String()},
	}
	env := setupTestEnv(t, routes, config.BreakerConfig{
		FailureThreshold: 10, Cooldown: 5*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	resp, err := env.client.Post("http://"+env.addr+"/", "text/plain", strings.NewReader("data"))
	if err == nil {
		resp.Body.Close()
	}
	if atomic.LoadInt64(&upstreamHits) != 0 {
		t.Fatalf("POST must not be retried, upstream received %d hits", upstreamHits)
	}
}

func TestHTTP_DynamicRouting(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	target := env.upstream.URL
	dynamicURL := "http://" + env.addr + "/proxy?target=" + url.QueryEscape(target+"/dynamic-path")
	resp, err := env.client.Get(dynamicURL)
	if err != nil {
		t.Fatalf("dynamic get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "path=/dynamic-path") {
		t.Fatalf("dynamic routing failed: %s", body)
	}
}

func TestWebSocket_Bidirectional(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	c, _, err := websocket.DefaultDialer.Dial(env.wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	for i := 0; i < 5; i++ {
		msg := fmt.Sprintf("hello-%d", i)
		if err := c.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
			t.Fatalf("write: %v", err)
		}
		_, recv, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		expected := "echo:" + msg
		if string(recv) != expected {
			t.Fatalf("expected %q, got %q", expected, recv)
		}
	}
}

func TestWebSocket_CircuitRejects(t *testing.T) {
	deadLn, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := deadLn.Addr().String()
	go func() {
		for {
			c, err := deadLn.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	defer deadLn.Close()

	routes := []config.RouteConfig{
		{Name: "wsbad", PathPrefix: "/ws", Upstream: "ws://" + deadAddr},
	}
	env := setupTestEnv(t, routes, config.BreakerConfig{
		FailureThreshold: 2, Cooldown: 10*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	for i := 0; i < 5; i++ {
		_, resp, err := websocket.DefaultDialer.Dial("ws://"+env.addr+"/ws", nil)
		if err == nil {
			t.Fatalf("attempt %d: expected dial failure", i)
		}
		if resp != nil {
			resp.Body.Close()
		}
	}

	resp, err := http.Get("http://" + env.addr + "/status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	defer resp.Body.Close()
	var status map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&status)
	breakers, _ := status["breakers"].([]any)
	if len(breakers) == 0 {
		t.Fatal("expected at least one breaker in status")
	}
	found := false
	for _, b := range breakers {
		bm, _ := b.(map[string]any)
		if bm["state"] == "open" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected an open breaker, got %+v", breakers)
	}
}

func TestStatusEndpoint(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status code %d", resp.StatusCode)
	}
	var status map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if status["service"] != "athena" {
		t.Fatalf("unexpected service: %v", status["service"])
	}
}

func TestGracefulShutdown_InflightCompletes(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})

	done := make(chan struct{})
	go func() {
		resp, err := env.client.Get("http://" + env.addr + "/slow")
		if err != nil {
			t.Errorf("slow request failed: %v", err)
			return
		}
		resp.Body.Close()
		close(done)
	}()

	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- env.srv.Shutdown(ctx)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not complete before shutdown")
	}

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not return")
	}

	env.upstream.Close()
	env.wsSrv.Close()
}

func TestGracefulShutdown_NewRequestsRejected(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = env.srv.Shutdown(ctx)

	client := &http.Client{Timeout: 2 * time.Second}
	_, err := client.Get("http://" + env.addr + "/hello")
	if err == nil {
		t.Fatal("expected connection refused after shutdown")
	}
}

func TestStatePersistenceAcrossRestart(t *testing.T) {
	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "state.json")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
	}))
	defer upstream.Close()

	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := listener.Addr().String()
	listener.Close()

	breakerCfg := config.BreakerConfig{FailureThreshold: 2, Cooldown: 30*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Minute}
	cfg := &config.Config{
		Listen:                  addr,
		StateFile:               stateFile,
		GracefulShutdownTimeout: 2 * time.Second,
		UpstreamTimeout:         3 * time.Second,
		CircuitBreaker:          breakerCfg,
		Logging:                 config.LoggingConfig{Level: "error"},
		Routes:                  []config.RouteConfig{{Name: "api", PathPrefix: "/", Upstream: upstream.URL}},
	}

	logger := obs.NewLogger("error", "text")
	srv1, _ := server.New(cfg, logger)
	go srv1.ListenAndServe()
	waitForReady(t, addr)

	for i := 0; i < 2; i++ {
		resp, _ := http.Get("http://" + addr + "/error")
		resp.Body.Close()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	srv1.Shutdown(shutdownCtx)
	cancel()

	if _, err := os.Stat(stateFile); err != nil {
		t.Fatalf("state file not created: %v", err)
	}

	srv2, _ := server.New(cfg, logger)
	go srv2.ListenAndServe()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		srv2.Shutdown(ctx)
		cancel()
	}()
	waitForReady(t, addr)

	resp, err := http.Get("http://" + addr + "/error")
	if err != nil {
		t.Fatalf("get after restart: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected circuit to remain open after restart, got %d", resp.StatusCode)
	}
}

func waitForReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c := &http.Client{Timeout: 200 * time.Millisecond}
		resp, err := c.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestHalfOpenConcurrentProbes(t *testing.T) {
	var concurrent int64
	var maxProbeConcurrent int64
	var mu sync.Mutex
	var isFailing atomic.Bool
	isFailing.Store(true)
	probeStarted := make(chan struct{}, 1)
	releaseProbe := make(chan struct{})
	var probeEntered atomic.Bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isFailing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		cur := atomic.AddInt64(&concurrent, 1)
		if !probeEntered.Swap(true) {
			mu.Lock()
			if cur > maxProbeConcurrent {
				maxProbeConcurrent = cur
			}
			mu.Unlock()
			probeStarted <- struct{}{}
			<-releaseProbe
		}
		atomic.AddInt64(&concurrent, -1)
		fmt.Fprint(w, "ok")
	}))
	defer upstream.Close()

	env := setupTestEnv(t, []config.RouteConfig{{Name: "api", PathPrefix: "/", Upstream: upstream.URL}}, config.BreakerConfig{
		FailureThreshold: 1, Cooldown: 150*time.Millisecond, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	resp, _ := env.client.Get("http://" + env.addr + "/")
	resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Fatalf("expected 500 to trip breaker, got %d", resp.StatusCode)
	}

	time.Sleep(250 * time.Millisecond)
	isFailing.Store(false)

	go func() {
		select {
		case <-probeStarted:
			time.Sleep(100 * time.Millisecond)
			releaseProbe <- struct{}{}
		case <-time.After(5 * time.Second):
			releaseProbe <- struct{}{}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := env.client.Get("http://" + env.addr + "/")
			if err == nil {
				resp.Body.Close()
			}
		}()
		time.Sleep(5 * time.Millisecond)
	}
	wg.Wait()

	mu.Lock()
	observed := maxProbeConcurrent
	mu.Unlock()
	if observed == 0 {
		t.Fatal("expected at least one probe to reach upstream")
	}
	if observed > 1 {
		t.Fatalf("expected at most 1 concurrent half-open probe, observed %d", observed)
	}
}

func TestIdleStateReclamation(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{
		FailureThreshold: 5, Cooldown: 10*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 150*time.Millisecond,
	})
	defer env.close()

	for i := 0; i < 5; i++ {
		target := fmt.Sprintf("http://127.0.0.1:%d/target-%d", 10000+i, i)
		u := "http://" + env.addr + "/proxy?target=" + url.QueryEscape(target)
		resp, _ := env.client.Get(u)
		if resp != nil {
			resp.Body.Close()
		}
	}

	resp, _ := env.client.Get("http://" + env.addr + "/status")
	var before map[string]any
	json.NewDecoder(resp.Body).Decode(&before)
	resp.Body.Close()

	time.Sleep(400 * time.Millisecond)

	env.client.Get("http://" + env.addr + "/healthz")

	resp2, _ := env.client.Get("http://" + env.addr + "/status")
	var after map[string]any
	json.NewDecoder(resp2.Body).Decode(&after)
	resp2.Body.Close()

	beforeBreakers, _ := before["breakers"].([]any)
	afterBreakers, _ := after["breakers"].([]any)
	if len(afterBreakers) >= len(beforeBreakers) {
		t.Fatalf("expected idle breakers to be reaped: before=%d after=%d", len(beforeBreakers), len(afterBreakers))
	}
}

func TestClientCancelReleasesResources(t *testing.T) {
	releaseCh := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		<-ctx.Done()
		close(releaseCh)
	}))
	defer upstream.Close()

	env := setupTestEnv(t, []config.RouteConfig{{Name: "api", PathPrefix: "/", Upstream: upstream.URL}}, config.BreakerConfig{
		FailureThreshold: 5, Cooldown: 10*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+env.addr+"/", nil)
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		resp.Body.Close()
	}

	select {
	case <-releaseCh:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream context was not cancelled when client disconnected")
	}
}

func TestMetricsEndpoint(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "athena_uptime_seconds") {
		t.Fatalf("metrics missing uptime: %s", body)
	}
	if !strings.Contains(string(body), "athena_circuit_breaker_state") {
		t.Fatalf("metrics missing breaker state: %s", body)
	}
}

type flakyListener struct {
	net.Listener
	failCount int64
	allowed   int64
}

func (f *flakyListener) Accept() (net.Conn, error) {
	for {
		c, err := f.Listener.Accept()
		if err != nil {
			return nil, err
		}
		n := atomic.AddInt64(&f.failCount, 1)
		if n <= f.allowed {
			c.Close()
			continue
		}
		return c, nil
	}
}

func TestRetryWithFlakyListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyListener{Listener: ln, allowed: 2}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "success")
	}))
	ts.Listener = flaky
	ts.Start()
	defer ts.Close()

	env := setupTestEnv(t, []config.RouteConfig{{Name: "r", PathPrefix: "/", Upstream: "http://" + ln.Addr().String()}}, config.BreakerConfig{
		FailureThreshold: 10, Cooldown: 5*time.Second, HalfOpenMaxProbes: 1, IdleTTL: 5*time.Second,
	})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "success" {
		t.Fatalf("expected success after retries, got %q", body)
	}
}

func TestDynamicRouteRejectsInvalidURL(t *testing.T) {
	env := setupTestEnv(t, nil, config.BreakerConfig{})
	defer env.close()

	resp, err := env.client.Get("http://" + env.addr + "/proxy/not-a-url")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid dynamic url, got %d", resp.StatusCode)
	}
}

func init() {
	_ = bufio.NewReader
	_ = url.Parse
}
