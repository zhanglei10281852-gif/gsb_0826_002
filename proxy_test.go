package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- 测试辅助 ----------

func baseCfg(routes ...RouteConfig) *Config {
	cfg := &Config{
		ListenAddr:      "127.0.0.1:0",
		UpstreamTimeout: Duration(3 * time.Second),
		ShutdownTimeout: Duration(5 * time.Second),
		Breaker:         BreakerSettings{FailureThreshold: 3, Cooldown: Duration(400 * time.Millisecond)},
		Retry:           RetrySettings{MaxAttempts: 2},
		Registry: RegistrySettings{
			MaxDynamicTargets: 64,
			IdleTTL:           Duration(time.Minute),
			SweepInterval:     Duration(20 * time.Millisecond),
		},
		Routes: routes,
	}
	setDefaults(cfg)
	return cfg
}

func newTestProxy(t *testing.T, cfg *Config) (*Proxy, *httptest.Server) {
	t.Helper()
	p := NewProxy(cfg)
	mux := http.NewServeMux()
	mux.HandleFunc(StatusPath, p.StatusHandler)
	mux.Handle("/", p)
	ts := httptest.NewServer(mux)
	t.Cleanup(func() { ts.Close(); p.Close() })
	return p, ts
}

// freePort 获取一个当前空闲的本地端口（随后立即释放，仅供随后绑定/连接测试）。
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func echoUpstream(t *testing.T, marker string) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s|%s %s", marker, r.Method, r.URL.Path)
	}))
	t.Cleanup(s.Close)
	return s
}

func get(t *testing.T, client *http.Client, url, host string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if host != "" {
		req.Host = host
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), resp.Header
}

func getStatus(t *testing.T, url string) StatusSnapshot {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	defer resp.Body.Close()
	var snap StatusSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	return snap
}

func findTarget(snap StatusSnapshot, key string) *TargetSnapshot {
	for i := range snap.Targets {
		if snap.Targets[i].Key == key {
			return &snap.Targets[i]
		}
	}
	return nil
}

// ---------- 1. HTTP 转发：主机+路径路由、前缀剥离 ----------

func TestHTTPRoutingHostAndPath(t *testing.T) {
	upA := echoUpstream(t, "A")
	upB := echoUpstream(t, "B")
	cfg := baseCfg(
		RouteConfig{Name: "api", Hosts: []string{"api.example"}, PathPrefix: "/api/", StripPrefix: true, Upstreams: []string{upA.URL}},
		RouteConfig{Name: "default", PathPrefix: "/", Upstreams: []string{upB.URL}},
	)
	_, ts := newTestProxy(t, cfg)

	code, body, _ := get(t, ts.Client(), ts.URL+"/api/hello", "api.example")
	if code != 200 || body != "A|GET /hello" {
		t.Fatalf("host+path 路由错误: code=%d body=%q", code, body)
	}
	// 同路径但主机不匹配 api.example → 落到默认路由。
	code, body, _ = get(t, ts.Client(), ts.URL+"/api/hello", "other.example")
	if code != 200 || body != "B|GET /api/hello" {
		t.Fatalf("主机不匹配时应走默认路由: code=%d body=%q", code, body)
	}
	code, body, _ = get(t, ts.Client(), ts.URL+"/other", "")
	if code != 200 || body != "B|GET /other" {
		t.Fatalf("默认路由错误: code=%d body=%q", code, body)
	}
}

// ---------- 2. 流式传输：响应边到边、请求体不整体缓冲 ----------

func TestStreamingResponseNotBuffered(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(200)
		fl := w.(http.Flusher)
		fmt.Fprintln(w, "chunk1")
		fl.Flush()
		time.Sleep(400 * time.Millisecond)
		fmt.Fprintln(w, "chunk2")
		fl.Flush()
	}))
	t.Cleanup(up.Close)

	_, ts := newTestProxy(t, baseCfg(RouteConfig{Name: "s", PathPrefix: "/", Upstreams: []string{up.URL}}))

	start := time.Now()
	resp, err := ts.Client().Get(ts.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	buf := make([]byte, 7)
	firstAt := time.Now()
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read chunk1: %v", err)
	}
	firstAt = time.Now()
	if string(buf) != "chunk1\n" {
		t.Fatalf("chunk1 = %q", buf)
	}
	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	total := time.Since(start)
	if firstAt.Sub(start) > 250*time.Millisecond {
		t.Fatalf("首个数据块到达耗时 %v，响应疑似被整体缓冲", firstAt.Sub(start))
	}
	if total < 350*time.Millisecond {
		t.Fatalf("总耗时 %v 过短，不符合上游时序", total)
	}
	if strings.TrimSpace(string(rest)) != "chunk2" {
		t.Fatalf("rest = %q", rest)
	}
}

func TestStreamingRequestBodyNotBuffered(t *testing.T) {
	gotPrefix := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 5)
		if _, err := io.ReadFull(r.Body, buf); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		close(gotPrefix) // 上游已收到前 5 字节——此时客户端尚未发送剩余部分
		rest, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "total=%d", 5+len(rest))
	}))
	t.Cleanup(up.Close)

	_, ts := newTestProxy(t, baseCfg(RouteConfig{Name: "s", PathPrefix: "/", Upstreams: []string{up.URL}}))

	pr, pw := io.Pipe()
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/upload", pr)
	respCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		resp, err := ts.Client().Do(req)
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp
	}()

	if _, err := pw.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gotPrefix: // 证明请求体是流式转发，而非整体缓冲后才发送
	case <-time.After(2 * time.Second):
		t.Fatal("上游未及时收到请求体前缀，疑似被缓冲")
	}
	if _, err := pw.Write([]byte("-world-rest")); err != nil {
		t.Fatal(err)
	}
	pw.Close()

	select {
	case err := <-errCh:
		t.Fatal(err)
	case resp := <-respCh:
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 || string(body) != "total=16" {
			t.Fatalf("code=%d body=%q", resp.StatusCode, body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("响应超时")
	}
}

// ---------- 3. WebSocket 端到端透传 ----------

func TestWebSocketThroughProxy(t *testing.T) {
	up := wsEchoServer(t)
	_, ts := newTestProxy(t, baseCfg(RouteConfig{Name: "ws", PathPrefix: "/", Upstreams: []string{up.URL}}))

	addr := strings.TrimPrefix(ts.URL, "http://")
	c := wsDial(t, addr, "/ws")
	defer c.close()
	for _, msg := range []string{"hello", "第二帧"} {
		c.send(t, msg)
		if got := c.recv(t); got != msg {
			t.Fatalf("ws echo = %q, want %q", got, msg)
		}
	}
}

// ---------- 4. 熔断：快速拒绝 + 可观察重试提示 ----------

func TestBreakerFastFailWithRetryAfter(t *testing.T) {
	dead := freePort(t)
	deadURL := fmt.Sprintf("http://127.0.0.1:%d", dead)

	cfg := baseCfg(RouteConfig{Name: "d", PathPrefix: "/", Upstreams: []string{deadURL}})
	cfg.Breaker.Cooldown = Duration(2 * time.Second)
	p, ts := newTestProxy(t, cfg)

	// 统计真实拨号次数，验证熔断后不再访问上游。
	var dials atomic.Int64
	orig := p.transport.DialContext
	p.transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return orig(ctx, network, addr)
	}

	for i := 0; i < 3; i++ {
		code, _, _ := get(t, ts.Client(), ts.URL+"/x", "")
		if code != http.StatusBadGateway {
			t.Fatalf("第 %d 次应 502, got %d", i+1, code)
		}
	}
	if dials.Load() != 3 {
		t.Fatalf("dials = %d, want 3", dials.Load())
	}

	// 达到阈值：快速拒绝，不再访问上游，且带 Retry-After 提示。
	code, body, hdr := get(t, ts.Client(), ts.URL+"/x", "")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("熔断后应 503, got %d (%s)", code, body)
	}
	if dials.Load() != 3 {
		t.Fatalf("熔断后仍访问上游, dials = %d", dials.Load())
	}
	ra, err := strconv.Atoi(hdr.Get("Retry-After"))
	if err != nil || ra <= 0 {
		t.Fatalf("缺少有效 Retry-After: %q", hdr.Get("Retry-After"))
	}

	snap := getStatus(t, ts.URL+StatusPath)
	tg := findTarget(snap, deadURL)
	if tg == nil || tg.State != "open" || tg.ConsecutiveFailures < 3 {
		t.Fatalf("状态接口未正确呈现熔断: %+v", tg)
	}
}

// ---------- 5. 半开状态：同一时刻只允许一个探测请求 ----------

func TestHalfOpenSingleProbeUnderConcurrency(t *testing.T) {
	port := freePort(t)
	target := fmt.Sprintf("http://127.0.0.1:%d", port)

	cfg := baseCfg(RouteConfig{Name: "h", PathPrefix: "/", Upstreams: []string{target}})
	cfg.Breaker.FailureThreshold = 2
	cfg.Breaker.Cooldown = Duration(400 * time.Millisecond)
	_, ts := newTestProxy(t, cfg)

	// 2 次失败 → 熔断。
	for i := 0; i < 2; i++ {
		if code, _, _ := get(t, ts.Client(), ts.URL+"/x", ""); code != 502 {
			t.Fatalf("预期 502, got %d", code)
		}
	}
	if code, _, _ := get(t, ts.Client(), ts.URL+"/x", ""); code != 503 {
		t.Fatalf("熔断后预期 503, got %d", code)
	}

	// 冷却结束后，在原端口启动真实上游（闸门处理：阻塞探测请求）。
	arrived := make(chan struct{}, 16)
	release := make(chan struct{})
	var hits atomic.Int64
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("重新绑定端口: %v", err)
	}
	up := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		arrived <- struct{}{}
		<-release
		w.WriteHeader(200)
		fmt.Fprint(w, "ok")
	})}
	go up.Serve(ln)
	t.Cleanup(func() { up.Close() })

	time.Sleep(500 * time.Millisecond) // 等待冷却结束

	const N = 10
	results := make(chan int, N)
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := ts.Client().Get(ts.URL + "/probe")
			if err != nil {
				results <- -1
				return
			}
			resp.Body.Close()
			results <- resp.StatusCode
		}()
	}

	// 探测请求应到达上游并阻塞；其余并发请求被 503 拒绝。
	select {
	case <-arrived:
	case <-time.After(2 * time.Second):
		t.Fatal("探测请求未到达上游")
	}
	deadline := time.After(2 * time.Second)
	rejected := 0
	for rejected < N-1 {
		select {
		case code := <-results:
			if code != 503 {
				t.Fatalf("探测在途期间的并发请求应 503, got %d", code)
			}
			rejected++
		case <-deadline:
			t.Fatalf("只收到 %d 个 503，并发探测未被限制为 1（上游 hits=%d）", rejected, hits.Load())
		}
	}
	if h := hits.Load(); h != 1 {
		t.Fatalf("半开期间上游被命中 %d 次，应为 1", h)
	}

	close(release) // 放行探测请求
	wg.Wait()
	close(results)
	probeOK := false
	for code := range results {
		if code == 200 {
			probeOK = true
		}
	}
	if !probeOK {
		t.Fatal("探测请求应成功")
	}

	// 探测成功 → 熔断恢复，后续请求全部放行。
	for i := 0; i < 5; i++ {
		if code, body, _ := get(t, ts.Client(), ts.URL+"/after", ""); code != 200 || body != "ok" {
			t.Fatalf("恢复后请求应 200, got %d %q", code, body)
		}
	}
}

// ---------- 6. 重试边界：仅安全重放，不重复提交 ----------

func TestRetryBoundary(t *testing.T) {
	dead := fmt.Sprintf("http://127.0.0.1:%d", freePort(t))
	var liveHits atomic.Int64
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		liveHits.Add(1)
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "LIVE %s %s body=%q", r.Method, r.URL.Path, body)
	}))
	t.Cleanup(live.Close)

	cfg := baseCfg(RouteConfig{Name: "r", PathPrefix: "/", Upstreams: []string{dead, live.URL}})
	_, ts := newTestProxy(t, cfg)

	// 可重放的 GET：第一个目标失败后自动重试到第二个目标并成功。
	code, body, _ := get(t, ts.Client(), ts.URL+"/retry-me", "")
	if code != 200 || !strings.Contains(body, "LIVE GET /retry-me") {
		t.Fatalf("GET 应重试成功: code=%d body=%q", code, body)
	}
	if liveHits.Load() != 1 {
		t.Fatalf("live 命中 %d 次, want 1", liveHits.Load())
	}

	// 再来一次 GET（轮询游标移动到 live 优先），使后续 POST 时游标回到 dead 优先。
	if code, _, _ := get(t, ts.Client(), ts.URL+"/again", ""); code != 200 {
		t.Fatalf("第二次 GET 应 200, got %d", code)
	}
	if liveHits.Load() != 2 {
		t.Fatalf("live 命中 %d 次, want 2", liveHits.Load())
	}

	// 携带请求体的 POST：不可安全重放，失败即 502，绝不重发到另一目标（防重复提交）。
	resp, err := ts.Client().Post(ts.URL+"/submit", "text/plain", strings.NewReader("payload-1"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 502 {
		t.Fatalf("POST 应 502（不重试）, got %d", resp.StatusCode)
	}
	if liveHits.Load() != 2 {
		t.Fatalf("POST 被重发到 live，造成重复提交风险（hits=%d）", liveHits.Load())
	}
}

// ---------- 7. 动态目标解析与目标隔离 ----------

func TestDynamicTargetsAndIsolation(t *testing.T) {
	live := echoUpstream(t, "LIVE")
	livePort := strings.TrimPrefix(live.URL, "http://127.0.0.1:")
	deadPort := freePort(t)

	cfg := baseCfg(RouteConfig{
		Name:       "dyn",
		PathPrefix: "/dyn/",
		Dynamic:    &DynamicSettings{Schemes: []string{"http"}, LoopbackOnly: true},
	})
	cfg.Breaker.Cooldown = Duration(2 * time.Second)
	_, ts := newTestProxy(t, cfg)

	// 运行时解析目标并转发。
	code, body, _ := get(t, ts.Client(), fmt.Sprintf("%s/dyn/127.0.0.1:%s/hello/world", ts.URL, livePort), "")
	if code != 200 || body != "LIVE|GET /hello/world" {
		t.Fatalf("动态解析错误: code=%d body=%q", code, body)
	}

	// 非回环目标被拒绝。
	code, _, _ = get(t, ts.Client(), ts.URL+"/dyn/8.8.8.8:80/x", "")
	if code != 400 {
		t.Fatalf("非回环目标应 400, got %d", code)
	}

	// 故障目标熔断。
	deadPath := fmt.Sprintf("%s/dyn/127.0.0.1:%d/x", ts.URL, deadPort)
	for i := 0; i < 3; i++ {
		if code, _, _ := get(t, ts.Client(), deadPath, ""); code != 502 {
			t.Fatalf("预期 502, got %d", code)
		}
	}
	code, _, hdr := get(t, ts.Client(), deadPath, "")
	if code != 503 || hdr.Get("Retry-After") == "" {
		t.Fatalf("故障目标应熔断 503 + Retry-After, got %d", code)
	}

	// 目标隔离：故障目标的熔断不影响其它目标。
	code, body, _ = get(t, ts.Client(), fmt.Sprintf("%s/dyn/127.0.0.1:%s/still-ok", ts.URL, livePort), "")
	if code != 200 || body != "LIVE|GET /still-ok" {
		t.Fatalf("目标隔离被破坏: code=%d body=%q", code, body)
	}

	snap := getStatus(t, ts.URL+StatusPath)
	deadKey := fmt.Sprintf("http://127.0.0.1:%d", deadPort)
	if tg := findTarget(snap, deadKey); tg == nil || tg.State != "open" || tg.Static {
		t.Fatalf("动态故障目标状态错误: %+v", tg)
	}
	if tg := findTarget(snap, live.URL); tg == nil || tg.State != "closed" {
		t.Fatalf("健康目标状态错误: %+v", tg)
	}
}

// ---------- 8. 调用方取消：不计入上游故障 ----------

func TestClientCancelNotCountedAsUpstreamFailure(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(600 * time.Millisecond)
		fmt.Fprint(w, "slow")
	}))
	t.Cleanup(up.Close)
	_, ts := newTestProxy(t, baseCfg(RouteConfig{Name: "s", PathPrefix: "/", Upstreams: []string{up.URL}}))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/slow", nil)
	resp, err := ts.Client().Do(req)
	if err == nil {
		resp.Body.Close()
	}
	time.Sleep(100 * time.Millisecond) // 等待代理侧收尾

	key := up.URL
	snap := getStatus(t, ts.URL+StatusPath)
	tg := findTarget(snap, key)
	if tg != nil && (tg.TotalFailures != 0 || tg.ConsecutiveFailures != 0) {
		t.Fatalf("调用方取消被误记为上游故障: %+v", tg)
	}
	// 上游仍然健康。
	if code, _, _ := get(t, ts.Client(), ts.URL+"/slow", ""); code != 200 {
		t.Fatalf("上游应健康: %d", code)
	}
}
