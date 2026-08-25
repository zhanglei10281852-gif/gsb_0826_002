package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Server 是一次运行的完整服务实例（代理 + 可选的独立状态端口）。
type Server struct {
	Proxy      *Proxy
	HTTPServer *http.Server
	// StatusServer 配置了独立 status_addr 时非空；否则状态接口复用代理端口。
	StatusServer *http.Server
}

// NewServer 根据配置装配服务（不开始监听）。
func NewServer(cfg *Config) *Server {
	p := NewProxy(cfg)
	mux := http.NewServeMux()
	if cfg.StatusAddr == "" {
		mux.HandleFunc(StatusPath, p.StatusHandler)
	}
	mux.Handle("/", p)

	s := &Server{Proxy: p}
	s.HTTPServer = &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ConnState:         p.ConnTracker().ConnState,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if cfg.StatusAddr != "" {
		sm := http.NewServeMux()
		sm.HandleFunc(StatusPath, p.StatusHandler)
		s.StatusServer = &http.Server{
			Addr:              cfg.StatusAddr,
			Handler:           sm,
			ReadHeaderTimeout: 10 * time.Second,
		}
	}
	return s
}

// Run 启动监听并阻塞直到 ctx 取消（收到停机信号），随后优雅停机：
// 1. 停止接收新连接；2. 等待在途请求完成（受 shutdown_timeout 限制）；
// 3. 关闭被劫持的 WebSocket 连接；4. 停止状态回收协程并释放资源。
func (s *Server) Run(ctx context.Context, shutdownTimeout time.Duration) error {
	errCh := make(chan error, 2)
	go func() {
		if err := s.HTTPServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	if s.StatusServer != nil {
		go func() {
			if err := s.StatusServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	log.Printf("收到停机信号，开始优雅停机（最长等待 %s）...", shutdownTimeout)
	shCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = s.HTTPServer.Shutdown(shCtx)
	if s.StatusServer != nil {
		_ = s.StatusServer.Shutdown(shCtx)
	}
	// Shutdown 不处理被劫持连接（WebSocket），显式关闭以释放资源。
	s.Proxy.ConnTracker().CloseHijacked()
	s.Proxy.Close()
	log.Printf("已停机。")
	return nil
}

func main() {
	cfgPath := flag.String("config", "config.json", "配置文件路径（JSON）")
	flag.Parse()

	cfg, err := LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("加载配置失败: %v", err)
	}

	srv := NewServer(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("反向代理监听于 %s", cfg.ListenAddr)
	if cfg.StatusAddr != "" {
		log.Printf("状态观测接口: http://%s%s", cfg.StatusAddr, StatusPath)
	} else {
		log.Printf("状态观测接口: http://%s%s", cfg.ListenAddr, StatusPath)
	}
	if err := srv.Run(ctx, cfg.ShutdownTimeout.Std()); err != nil {
		log.Fatalf("运行失败: %v", err)
	}
}
