package ewelink

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// wsConn is one client websocket. Frames are RFC 6455. The cloud socket
// is small enough to own: a text frame in, a text frame out, and a pong
// for each ping. A new module would be the whole of that.
type wsConn struct {
	c         net.Conn
	r         *bufio.Reader
	writeMu   sync.Mutex
	closeOnce sync.Once
}

func dialWS(ctx context.Context, host, port string) (*wsConn, error) {
	d := &tls.Dialer{Config: &tls.Config{ServerName: host}}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, err
	}
	ws, err := clientUpgrade(conn, net.JoinHostPort(host, port), "/api/ws")
	if err != nil {
		conn.Close()
		return nil, err
	}
	return ws, nil
}

func clientUpgrade(conn net.Conn, host, path string) (*wsConn, error) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	nonce := base64.StdEncoding.EncodeToString(key)
	var req strings.Builder
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\n", path)
	fmt.Fprintf(&req, "Host: %s\r\n", host)
	req.WriteString("Upgrade: websocket\r\n")
	req.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&req, "Sec-WebSocket-Key: %s\r\n", nonce)
	req.WriteString("Sec-WebSocket-Version: 13\r\n\r\n")
	if _, err := conn.Write([]byte(req.String())); err != nil {
		return nil, err
	}
	r := bufio.NewReader(conn)
	status, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.Contains(status, "101") {
		return nil, fmt.Errorf("eWeLink websocket: %s", strings.TrimSpace(status))
	}
	want := wsAccept(nonce)
	var accept string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		if line == "\r\n" || line == "\n" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Sec-WebSocket-Accept") {
			accept = strings.TrimSpace(value)
		}
	}
	if accept != want {
		return nil, fmt.Errorf("eWeLink websocket: bad handshake")
	}
	return &wsConn{c: conn, r: r}, nil
}

func wsAccept(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func (c *wsConn) WriteText(p []byte) error {
	return c.writeFrame(0x1, p)
}

func (c *wsConn) writeFrame(op byte, p []byte) error {
	if c == nil {
		return fmt.Errorf("eWeLink websocket: closed")
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.c.SetWriteDeadline(time.Now().Add(20 * time.Second))
	mask := make([]byte, 4)
	if _, err := rand.Read(mask); err != nil {
		return err
	}
	header := []byte{0x80 | op}
	n := len(p)
	switch {
	case n < 126:
		header = append(header, byte(n)|0x80)
	case n < 65536:
		header = append(header, 126|0x80, byte(n>>8), byte(n))
	default:
		return fmt.Errorf("eWeLink websocket: message too large")
	}
	header = append(header, mask...)
	frame := make([]byte, len(header)+n)
	copy(frame, header)
	for i := range p {
		frame[len(header)+i] = p[i] ^ mask[i%4]
	}
	_, err := c.c.Write(frame)
	return err
}

// readText returns the next data message. A ping is answered here, so the
// caller only sees device traffic. wait is how long one frame may sit
// quiet before the socket is treated as dead. Zero waits without a deadline.
func (c *wsConn) readText(wait time.Duration) ([]byte, error) {
	var buf []byte
	for {
		fin, op, p, err := c.readFrame(wait)
		if err != nil {
			return nil, err
		}
		switch op {
		case 0x1:
			buf = append(buf[:0], p...)
		case 0x0:
			buf = append(buf, p...)
		case 0x8:
			return nil, io.EOF
		case 0x9:
			if err := c.writeFrame(0xA, p); err != nil {
				return nil, err
			}
			continue
		default:
			continue
		}
		if fin {
			if len(buf) > 1<<20 {
				return nil, fmt.Errorf("eWeLink websocket: message too large")
			}
			return buf, nil
		}
	}
}

func (c *wsConn) readFrame(wait time.Duration) (fin bool, op byte, p []byte, err error) {
	if wait > 0 {
		_ = c.c.SetReadDeadline(time.Now().Add(wait))
	}
	var h [2]byte
	if _, err = io.ReadFull(c.r, h[:]); err != nil {
		return false, 0, nil, err
	}
	if h[0]&0x70 != 0 {
		return false, 0, nil, fmt.Errorf("eWeLink websocket: bad frame")
	}
	fin = h[0]&0x80 != 0
	op = h[0] & 0x0f
	masked := h[1]&0x80 != 0
	n := int(h[1] & 0x7f)
	switch n {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(c.r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		n = int(ext[0])<<8 | int(ext[1])
	case 127:
		return false, 0, nil, fmt.Errorf("eWeLink websocket: message too large")
	}
	if n > 1<<20 {
		return false, 0, nil, fmt.Errorf("eWeLink websocket: message too large")
	}
	var mask [4]byte
	if masked {
		if _, err = io.ReadFull(c.r, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	p = make([]byte, n)
	if _, err = io.ReadFull(c.r, p); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range p {
			p[i] ^= mask[i%4]
		}
	}
	return fin, op, p, nil
}

func (c *wsConn) Close() error {
	if c == nil {
		return nil
	}
	var err error
	c.closeOnce.Do(func() {
		// Closing the socket unblocks a read. A close frame would wait for
		// the peer to read it, and a peer that has already gone keeps the
		// read stuck behind that write.
		err = c.c.Close()
	})
	return err
}
