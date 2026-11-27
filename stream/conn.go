package stream

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// conn is a minimal RFC 6455 client connection. The CoinBoss stream is
// push-only: the client never sends data frames, so only masked control
// frames (pong, close, ping) are written.
type conn struct {
	nc        net.Conn
	br        *bufio.Reader
	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
const maxMessageSize = 16 << 20

// dialConn performs the TCP/TLS connect and the WebSocket opening
// handshake, returning a ready connection.
func dialConn(ctx context.Context, rawURL string, handshakeTimeout time.Duration) (*conn, error) {
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("coinboss stream: bad url: %w", err)
	}
	host := u.Hostname()
	port := u.Port()
	switch u.Scheme {
	case "ws":
		if port == "" {
			port = "80"
		}
	case "wss":
		if port == "" {
			port = "443"
		}
	default:
		return nil, fmt.Errorf("coinboss stream: unsupported scheme %q", u.Scheme)
	}

	d := &net.Dialer{}
	addr := net.JoinHostPort(host, port)
	var nc net.Conn
	if u.Scheme == "wss" {
		tlsDialer := &tls.Dialer{NetDialer: d, Config: &tls.Config{ServerName: host}}
		nc, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		nc, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("coinboss stream: dial %s: %w", addr, err)
	}
	deadline, _ := ctx.Deadline()
	_ = nc.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = nc.Close() })
	br, err := upgradeConn(nc, u)
	stop()
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		_ = nc.Close()
		return nil, err
	}
	_ = nc.SetDeadline(time.Time{})
	return &conn{nc: nc, br: br}, nil
}

func upgradeConn(nc net.Conn, u *url.URL) (*bufio.Reader, error) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	encodedKey := base64.StdEncoding.EncodeToString(key)
	path := u.RequestURI()
	if path == "" {
		path = "/"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "GET %s HTTP/1.1\r\n", path)
	fmt.Fprintf(&b, "Host: %s\r\n", u.Host)
	b.WriteString("Upgrade: websocket\r\n")
	b.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&b, "Sec-WebSocket-Key: %s\r\n", encodedKey)
	b.WriteString("Sec-WebSocket-Version: 13\r\n")
	b.WriteString("User-Agent: coinboss-go\r\n")
	b.WriteString("\r\n")
	if _, err := nc.Write([]byte(b.String())); err != nil {
		return nil, fmt.Errorf("coinboss stream: handshake write: %w", err)
	}

	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		return nil, fmt.Errorf("coinboss stream: handshake read: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return nil, fmt.Errorf("coinboss stream: handshake failed: HTTP %d", resp.StatusCode)
	}
	if !headerHasToken(resp.Header, "Upgrade", "websocket") || !headerHasToken(resp.Header, "Connection", "upgrade") {
		return nil, fmt.Errorf("coinboss stream: missing WebSocket upgrade headers")
	}
	sum := sha1.Sum([]byte(encodedKey + wsGUID))
	want := base64.StdEncoding.EncodeToString(sum[:])
	if resp.Header.Get("Sec-WebSocket-Accept") != want {
		return nil, fmt.Errorf("coinboss stream: bad Sec-WebSocket-Accept")
	}

	return br, nil
}

func headerHasToken(h http.Header, key, want string) bool {
	for _, value := range h.Values(key) {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// readMessage returns the payload of the next complete text/binary
// message. Control frames are handled transparently: pings are answered
// with pongs, a close frame returns io.EOF.
func (c *conn) readMessage() ([]byte, error) {
	var msg []byte
	for {
		fin, op, payload, err := c.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case opPing:
			if err := c.writeControl(opPong, payload); err != nil {
				return nil, err
			}
			continue
		case opPong:
			continue
		case opClose:
			_ = c.closeWithPayload(payload)
			return nil, io.EOF
		case opText, opBinary, opContinuation:
			if len(payload) > maxMessageSize-len(msg) {
				return nil, fmt.Errorf("coinboss stream: message exceeds 16 MiB")
			}
			msg = append(msg, payload...)
			if fin {
				return msg, nil
			}
		default:
			// unknown opcode — ignore
		}
	}
}

func (c *conn) readFrame() (fin bool, op byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err = io.ReadFull(c.br, hdr[:]); err != nil {
		return
	}
	fin = hdr[0]&0x80 != 0
	op = hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	n := uint64(hdr[1] & 0x7F)
	switch n {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		n = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		n = binary.BigEndian.Uint64(ext[:])
	}
	if n > maxMessageSize {
		err = fmt.Errorf("coinboss stream: frame too large (%d bytes)", n)
		return
	}
	var mask [4]byte
	if masked {
		if _, err = io.ReadFull(c.br, mask[:]); err != nil {
			return
		}
	}
	payload = make([]byte, n)
	if _, err = io.ReadFull(c.br, payload); err != nil {
		return
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return
}

// writeFrame emits one masked frame (clients must mask per RFC 6455).
func (c *conn) writeFrame(op byte, payload []byte) error {
	var buf []byte
	buf = append(buf, 0x80|op)
	n := len(payload)
	switch {
	case n < 126:
		buf = append(buf, 0x80|byte(n))
	case n < 65536:
		buf = append(buf, 0x80|126, byte(n>>8), byte(n))
	default:
		buf = append(buf, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		buf = append(buf, ext[:]...)
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	buf = append(buf, mask[:]...)
	for i, b := range payload {
		buf = append(buf, b^mask[i%4])
	}
	_, err := c.nc.Write(buf)
	return err
}

func (c *conn) writeControl(op byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.nc.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	if len(payload) > 125 {
		payload = payload[:125]
	}
	return c.writeFrame(op, payload)
}

// ping sends a protocol-level ping.
func (c *conn) ping() error { return c.writeControl(opPing, nil) }

// close sends a close frame and closes the TCP connection.
func (c *conn) close() error {
	return c.closeWithPayload(nil)
}

func (c *conn) closeWithPayload(payload []byte) error {
	c.closeOnce.Do(func() {
		_ = c.writeControl(opClose, payload)
		c.closeErr = c.nc.Close()
	})
	return c.closeErr
}

// setReadDeadline arms the read deadline; zero clears it.
func (c *conn) setReadDeadline(t time.Time) { _ = c.nc.SetReadDeadline(t) }
