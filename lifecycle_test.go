package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func waitForServer(t *testing.T, url string) {
	t.Helper()
	client := &http.Client{Timeout: 200 * time.Millisecond}
	for i := 0; i < 100; i++ {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("服务未就绪: %s", url)
}

// 混合上游：/slow 慢响应，其余路径若是 WebSocket 则回声，否则回显路径。
func mixedUpstream(t *testing.T) (addr string, closeFn func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			hj := w.(http.Hijacker)
			conn, rw, err := hj.Hijack()
			if err != nil {
				return
			}
			fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", wsAccept(r.Header.Get("Sec-WebSocket-Key")))
			_ = rw.Flush()
			go func() {
				defer conn.Close()
				for {
					op, payload, err := wsReadFrame(rw.Reader)
					if err != nil {
						return
					}
					if op == 0x8 {
						return
					}
					if wsWriteFrame(rw, op, payload, false) != nil || rw.Flush() != nil {
						return
					}
				}
			}()
			return
		}
		if r.URL.Path == "/slow" {
			time.Sleep(400 * time.Millisecond)
		}
		fmt.Fprintf(w, "up:%s", r.URL.Path)
	})}
	go srv.Serve(ln)
	return ln.Addr().String(), func() { srv.Close() }
}

// 优雅停机：在途请求完成、被劫持的 WebSocket 连接被关闭、资源被释放。
func TestGracefulShutdown(t *testing.T) {
	upAddr, upClose := mixedUpstream(t)
	defer upClose()

	port := freePort(t)
	listen := fmt.Sprintf("127.0.0.1:%d", port)
	cfg := baseCfg(RouteConfig{Name: "all", PathPrefix: "/", Upstreams: []string{"http://" + upAddr}})
	cfg.ListenAddr = listen

	srv := NewServer(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- srv.Run(ctx, 3*time.Second) }()
	waitForServer(t, "http://"+listen+StatusPath)

	// 建立一条 WebSocket 长连接（被劫持连接）。
	ws := wsDial(t, listen, "/ws")
	ws.send(t, "ping")
	if got := ws.recv(t); got != "ping" {
		t.Fatalf("ws echo = %q", got)
	}

	// 发起在途慢请求。
	slowResult := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + listen + "/slow")
		if err != nil {
			slowResult <- -1
			return
		}
		resp.Body.Close()
		slowResult <- resp.StatusCode
	}()
	time.Sleep(50 * time.Millisecond) // 确保慢请求已进入上游

	cancel() // 触发停机

	// 停机不应打断在途请求。
	select {
	case code := <-slowResult:
		if code != 200 {
			t.Fatalf("在途请求被停机打断, code=%d", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("在途请求未在停机宽限期内完成")
	}

	// 停机完成后：WebSocket 连接应被显式关闭，资源释放。
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run 返回错误: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run 未及时返回")
	}
	ws.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := wsReadFrame(ws.r); err == nil {
		t.Fatal("停机后被劫持的 WebSocket 连接应被关闭")
	}

	// 新连接被拒绝。
	if _, err := http.Get("http://" + listen + "/x"); err == nil {
		t.Fatal("停机后不应接受新请求")
	}
}

// 配置持久化：同一配置文件在服务重启后可继续使用。
func TestConfigPersistsAcrossRestart(t *testing.T) {
	up := echoUpstream(t, "UP")
	port := freePort(t)
	listen := fmt.Sprintf("127.0.0.1:%d", port)

	cfgPath := filepath.Join(t.TempDir(), "config.json")
	cfgJSON := fmt.Sprintf(`{
  "listen_addr": %q,
  "shutdown_timeout": "3s",
  "breaker": {"failure_threshold": 3, "cooldown": "1s"},
  "retry": {"max_attempts": 2},
  "routes": [
    {"name": "web", "hosts": ["*"], "path_prefix": "/", "upstreams": [%q]}
  ]
}`, listen, up.URL)
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	for round := 1; round <= 2; round++ {
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("第 %d 次加载配置失败: %v", round, err)
		}
		srv := NewServer(cfg)
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- srv.Run(ctx, 3*time.Second) }()
		waitForServer(t, "http://"+listen+StatusPath)

		code, body, _ := get(t, http.DefaultClient, "http://"+listen+"/hello", "")
		if code != 200 || body != "UP|GET /hello" {
			t.Fatalf("第 %d 次运行转发错误: code=%d body=%q", round, code, body)
		}
		// 状态接口可用且呈现路由信息。
		snap := getStatus(t, "http://"+listen+StatusPath)
		if len(snap.Routes) != 1 || snap.Routes[0].Name != "web" {
			data, _ := json.Marshal(snap.Routes)
			t.Fatalf("状态接口路由信息错误: %s", data)
		}

		cancel()
		select {
		case err := <-runDone:
			if err != nil {
				t.Fatalf("第 %d 次停机出错: %v", round, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("第 %d 次停机超时", round)
		}
	}
}
