package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 本文件实现最小化的 WebSocket 协议（RFC 6455）客户端与服务端，
// 仅用于测试，避免引入任何外部依赖。

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func wsAccept(key string) string {
	h := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(h[:])
}

// wsReadFrame 读取一个数据帧（自动处理掩码，不支持分片）。
func wsReadFrame(r io.Reader) (opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode = hdr[0] & 0x0f
	masked := hdr[1]&0x80 != 0
	ln := uint64(hdr[1] & 0x7f)
	switch ln {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		ln = uint64(ext[0])<<8 | uint64(ext[1])
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		for _, b := range ext {
			ln = ln<<8 | uint64(b)
		}
	}
	var mask [4]byte
	if masked {
		if _, err = io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload = make([]byte, ln)
	if _, err = io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return opcode, payload, nil
}

// wsWriteFrame 写出一个数据帧；客户端帧必须带掩码。
func wsWriteFrame(w io.Writer, opcode byte, payload []byte, mask bool) error {
	hdr := []byte{0x80 | opcode}
	n := len(payload)
	maskBit := byte(0)
	if mask {
		maskBit = 0x80
	}
	switch {
	case n < 126:
		hdr = append(hdr, maskBit|byte(n))
	case n < 65536:
		hdr = append(hdr, maskBit|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, maskBit|127, 0, 0, 0, 0, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if !mask {
		_, err := w.Write(payload)
		return err
	}
	var key [4]byte = [4]byte{0x12, 0x34, 0x56, 0x78}
	if _, err := w.Write(key[:]); err != nil {
		return err
	}
	masked := make([]byte, n)
	for i, b := range payload {
		masked[i] = b ^ key[i%4]
	}
	_, err := w.Write(masked)
	return err
}

// wsEchoServer 返回一个真实监听的本地 WebSocket 回声上游。
func wsEchoServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "not a websocket", http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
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
				if op == 0x8 { // close
					_ = wsWriteFrame(rw, 0x8, payload, false)
					_ = rw.Flush()
					return
				}
				if err := wsWriteFrame(rw, op, payload, false); err != nil {
					return
				}
				_ = rw.Flush()
			}
		}()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// wsConn 是一个通过代理建立的 WebSocket 客户端连接。
type wsConn struct {
	conn net.Conn
	r    *bufio.Reader
}

// wsDial 通过 HTTP 代理地址（host:port）发起 WebSocket 握手。
func wsDial(t *testing.T, proxyAddr, path string) *wsConn {
	t.Helper()
	conn, err := net.Dial("tcp", proxyAddr)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", path, proxyAddr, key)
	r := bufio.NewReader(conn)
	// 读取状态行与响应头。
	status, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("ws handshake read: %v", err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("ws handshake failed: %s", strings.TrimSpace(status))
	}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("ws handshake header: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	return &wsConn{conn: conn, r: r}
}

func (c *wsConn) send(t *testing.T, msg string) {
	t.Helper()
	if err := wsWriteFrame(c.conn, 0x1, []byte(msg), true); err != nil {
		t.Fatalf("ws send: %v", err)
	}
}

func (c *wsConn) recv(t *testing.T) string {
	t.Helper()
	op, payload, err := wsReadFrame(c.r)
	if err != nil {
		t.Fatalf("ws recv: %v", err)
	}
	if op != 0x1 {
		t.Fatalf("ws recv opcode=%x, want text", op)
	}
	return string(payload)
}

func (c *wsConn) close() { c.conn.Close() }
