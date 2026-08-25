package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"athena/internal/circuit"

	"github.com/gorilla/websocket"
)

type WSProxy struct {
	registry   *circuit.Registry
	dialer     *websocket.Dialer
	upgrader   *websocket.Upgrader
	writeWait  time.Duration
	pongWait   time.Duration
	pingPeriod time.Duration
}

type WSProxyConfig struct {
	Registry         *circuit.Registry
	ReadLimit        int64
	HandshakeTimeout time.Duration
}

func NewWSProxy(cfg WSProxyConfig) *WSProxy {
	handshake := cfg.HandshakeTimeout
	if handshake <= 0 {
		handshake = 10 * time.Second
	}
	return &WSProxy{
		registry: cfg.Registry,
		dialer: &websocket.Dialer{
			Proxy:            nil,
			HandshakeTimeout: handshake,
		},
		upgrader: &websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			CheckOrigin:     func(r *http.Request) bool { return true },
		},
		writeWait:  10 * time.Second,
		pongWait:   60 * time.Second,
		pingPeriod: 54 * time.Second,
	}
}

func (p *WSProxy) ServeHTTP(w http.ResponseWriter, req *http.Request, target *url.URL) error {
	breakerKey := target.Scheme + "://" + target.Host
	br := p.registry.Get(breakerKey)

	decision, report := br.Allow()
	if decision == circuit.DecisionReject {
		w.Header().Set("Retry-After", "5")
		w.Header().Set("X-Athena-Circuit", "open")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"upstream circuit open"}`)
		return ErrCircuitOpen
	}

	upstreamURL := *target
	upstreamURL.Scheme = strings.Replace(upstreamURL.Scheme, "http", "ws", 1)
	upstreamURL.Path = req.URL.Path
	upstreamURL.RawQuery = req.URL.RawQuery

	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	upstreamHeaders := http.Header{}
	for k, v := range filterHeaders(req.Header) {
		if strings.HasPrefix(k, "Sec-Websocket") {
			continue
		}
		upstreamHeaders[k] = v
	}
	upstreamConn, resp, err := p.dialer.DialContext(ctx, upstreamURL.String(), upstreamHeaders)
	if err != nil {
		report(false)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, `{"error":"upstream unavailable"}`)
		return fmt.Errorf("dial upstream: %w", err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}

	clientConn, err := p.upgrader.Upgrade(w, req, nil)
	if err != nil {
		report(false)
		_ = upstreamConn.Close()
		return fmt.Errorf("upgrade client: %w", err)
	}
	clientConn.SetReadLimit(1 << 20)

	report(true)

	p.proxyLoop(clientConn, upstreamConn)
	return nil
}

func (p *WSProxy) proxyLoop(client, upstream *websocket.Conn) {
	var wg sync.WaitGroup
	wg.Add(4)

	stop := make(chan struct{})
	closeOnce := sync.Once{}
	closeBoth := func() {
		closeOnce.Do(func() {
			close(stop)
			_ = client.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				time.Now().Add(p.writeWait))
			_ = upstream.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				time.Now().Add(p.writeWait))
			_ = client.Close()
			_ = upstream.Close()
		})
	}

	go func() {
		defer wg.Done()
		p.copyConn(upstream, client)
		closeBoth()
	}()

	go func() {
		defer wg.Done()
		p.copyConn(client, upstream)
		closeBoth()
	}()

	go func() {
		defer wg.Done()
		p.sendPings(client, stop)
	}()

	go func() {
		defer wg.Done()
		p.sendPings(upstream, stop)
	}()

	wg.Wait()
}

func (p *WSProxy) copyConn(dst, src *websocket.Conn) {
	for {
		mt, msg, err := src.ReadMessage()
		if err != nil {
			return
		}
		if mt != websocket.BinaryMessage && mt != websocket.TextMessage {
			continue
		}
		dst.SetWriteDeadline(time.Now().Add(p.writeWait))
		if err := dst.WriteMessage(mt, msg); err != nil {
			return
		}
	}
}

func (p *WSProxy) sendPings(c *websocket.Conn, stop <-chan struct{}) {
	ticker := time.NewTicker(p.pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := c.WriteControl(websocket.PingMessage, nil, time.Now().Add(p.writeWait)); err != nil {
				return
			}
		}
	}
}

func filterHeaders(h http.Header) http.Header {
	out := http.Header{}
	hopByHop := map[string]bool{
		"Connection":          true,
		"Upgrade":             true,
		"Proxy-Connection":    true,
		"Proxy-Authenticate":  true,
		"Proxy-Authorization": true,
		"Te":                  true,
		"Trailer":             true,
		"Transfer-Encoding":   true,
	}
	for k, v := range h {
		if hopByHop[k] {
			continue
		}
		out[k] = v
	}
	return out
}

func IsWebSocketRequest(req *http.Request) bool {
	return strings.EqualFold(req.Header.Get("Upgrade"), "websocket") &&
		strings.Contains(strings.ToLower(req.Header.Get("Connection")), "upgrade")
}
