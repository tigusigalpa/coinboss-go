package stream

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// wsTestServer is a minimal RFC 6455 server for tests: it performs the
// opening handshake and lets the test drive frames.
type wsTestServer struct {
	ln     net.Listener
	conn   net.Conn
	br     *bufio.Reader
	accept chan net.Conn
}

func newWSTestServer(t *testing.T) *wsTestServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &wsTestServer{ln: ln, accept: make(chan net.Conn, 4)}
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			s.accept <- nc
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

// handshake performs the server side of the upgrade on the next accepted
// connection and returns it. Call it from the main test goroutine while
// the client connects in the background.
func (s *wsTestServer) handshake(t *testing.T) net.Conn {
	var nc net.Conn
	select {
	case nc = <-s.accept:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for client connect")
	}
	br := bufio.NewReader(nc)
	req, err := http.ReadRequest(br)
	if err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	if !strings.Contains(strings.ToLower(req.Header.Get("Upgrade")), "websocket") {
		t.Fatalf("not a ws handshake: %v", req.Header)
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	sum := sha1.Sum([]byte(key + wsGUID))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	if _, err := fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\n"+
		"Upgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Accept: %s\r\n\r\n", accept); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	s.conn, s.br = nc, br
	return nc
}

// writeFrame writes an unmasked server frame.
func (s *wsTestServer) writeFrame(t *testing.T, op byte, payload []byte) {
	s.writeFrameFin(t, true, op, payload)
}

func (s *wsTestServer) writeFrameFin(t *testing.T, fin bool, op byte, payload []byte) {
	var hdr []byte
	b0 := op
	if fin {
		b0 |= 0x80
	}
	n := len(payload)
	switch {
	case n < 126:
		hdr = []byte{b0, byte(n)}
	case n < 65536:
		hdr = []byte{b0, 126, byte(n >> 8), byte(n)}
	default:
		hdr = []byte{b0, 127}
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		hdr = append(hdr, ext[:]...)
	}
	if _, err := s.conn.Write(append(hdr, payload...)); err != nil {
		t.Fatalf("frame write: %v", err)
	}
}

// readClientFrame reads one masked client frame (control frames from the
// SDK: pong/close/ping).
func (s *wsTestServer) readClientFrame(t *testing.T) (byte, []byte) {
	var hdr [2]byte
	if _, err := io.ReadFull(s.br, hdr[:]); err != nil {
		t.Fatalf("client frame hdr: %v", err)
	}
	op := hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	n := int(hdr[1] & 0x7F)
	if n == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(s.br, ext[:]); err != nil {
			t.Fatal(err)
		}
		n = int(binary.BigEndian.Uint16(ext[:]))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(s.br, mask[:]); err != nil {
			t.Fatal(err)
		}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(s.br, payload); err != nil {
		t.Fatal(err)
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload
}

func (s *wsTestServer) url() string {
	return "ws://" + s.ln.Addr().String() + "/ws"
}

// connect runs Connect in the background while the test performs the
// server handshake in the foreground.
func connect(t *testing.T, c *Client, srv *wsTestServer) *Conn {
	res := make(chan struct {
		conn *Conn
		err  error
	}, 1)
	go func() {
		conn, err := c.Connect(context.Background())
		res <- struct {
			conn *Conn
			err  error
		}{conn, err}
	}()
	srv.handshake(t)
	r := <-res
	if r.err != nil {
		t.Fatalf("connect: %v", r.err)
	}
	return r.conn
}

func TestConnReadText(t *testing.T) {
	srv := newWSTestServer(t)
	c := New(WithURL(srv.url()))
	conn := connect(t, c, srv)

	srv.writeFrame(t, opText, []byte(`{"type":"price","symbol":"BTCUSDT","price":95000.5,"ts":1795770000000}`))
	ev, err := conn.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != EventPrice || ev.Price == nil || ev.Price.Symbol != "BTCUSDT" || ev.Price.Price != 95000.5 {
		t.Fatalf("bad event: %+v", ev)
	}
}

func TestUpgradeHandshakePreservesBufferedFrame(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close() })
	t.Cleanup(func() { _ = peer.Close() })
	_ = local.SetDeadline(time.Now().Add(2 * time.Second))
	_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
	completed := make(chan error, 1)
	go func() {
		req, err := http.ReadRequest(bufio.NewReader(peer))
		if err != nil {
			completed <- err
			return
		}
		if req.URL.RequestURI() != "/ws?market=futures" || req.Host != "coinboss.test" {
			completed <- fmt.Errorf("unexpected handshake: %s %s", req.Host, req.URL)
			return
		}
		key := req.Header.Get("Sec-WebSocket-Key")
		sum := sha1.Sum([]byte(key + wsGUID))
		payload := `{"type":"price","symbol":"BTCUSDT","price":95000}`
		_, err = fmt.Fprintf(peer, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"+
			"Connection: keep-alive, Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n%s%s",
			base64.StdEncoding.EncodeToString(sum[:]), []byte{0x81, byte(len(payload))}, payload)
		completed <- err
	}()
	br, err := upgradeConn(local, &url.URL{Scheme: "ws", Host: "coinboss.test", Path: "/ws", RawQuery: "market=futures"})
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	cn := &Conn{nc: &conn{nc: local, br: br}}
	ev, err := cn.Next()
	if err != nil || ev.Type != EventPrice || ev.Price.Symbol != "BTCUSDT" {
		t.Fatalf("first event: %v, %v", ev, err)
	}
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}

func TestConnCloseUnblocksRead(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close() })
	t.Cleanup(func() { _ = peer.Close() })
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	cn := &Conn{nc: &conn{nc: local, br: bufio.NewReader(local)}}
	done := make(chan error, 1)
	go func() {
		_, err := cn.Next()
		done <- err
	}()
	if err := cn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cn.Close(); err != nil {
		t.Fatalf("repeated close: %v", err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("read succeeded after closing connection")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read stayed blocked after closing connection")
	}
}

func TestConnFragmented(t *testing.T) {
	srv := newWSTestServer(t)
	c := New(WithURL(srv.url()))
	conn := connect(t, c, srv)

	srv.writeFrameFin(t, false, opText, []byte(`{"type":"price","symbol":"ETH`))
	srv.writeFrameFin(t, true, opContinuation, []byte(`USDT","price":3000,"ts":1}`))
	ev, err := conn.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != EventPrice || ev.Price.Symbol != "ETHUSDT" {
		t.Fatalf("bad event: %+v", ev)
	}
}

func TestConnPingPongAndClose(t *testing.T) {
	srv := newWSTestServer(t)
	c := New(WithURL(srv.url()))
	conn := connect(t, c, srv)

	// server ping -> client must reply pong (read happens inside Next)
	srv.writeFrame(t, opPing, []byte("x"))
	nextRes := make(chan error, 1)
	go func() {
		_, err := conn.Next()
		nextRes <- err
	}()
	op, _ := srv.readClientFrame(t)
	if op != opPong {
		t.Fatalf("want pong, got op %d", op)
	}

	// orderly server close -> io.EOF
	srv.writeFrame(t, opClose, nil)
	if err := <-nextRes; err != io.EOF {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

func TestParseEventAllTypes(t *testing.T) {
	hist := `{"type":"history","data":[{"id":1,"exchange":"binance","symbol":"BTCUSDT","side":"LONG","price":"95000.5","qty":"0.1","value_usd":"9500.05","timestamp":1795770000000}]}`
	ev, err := parseEvent([]byte(hist))
	if err != nil || ev == nil {
		t.Fatalf("history: %v", err)
	}
	if ev.Type != EventHistory || len(ev.Liquidations) != 1 {
		t.Fatalf("history event: %+v", ev)
	}
	l := ev.Liquidations[0]
	if l.Exchange != "binance" || l.Side != "LONG" || l.Timestamp != 1795770000000 {
		t.Fatalf("liq fields: %+v", l)
	}
	if f, _ := l.ValueUSD.Float(); f != 9500.05 {
		t.Fatalf("value_usd: %v", f)
	}

	snap := `{"type":"price_snapshot","data":{"BTCUSDT":95000,"ETHUSDT":3000.5},"ts":1795770000001}`
	ev, _ = parseEvent([]byte(snap))
	if ev.Type != EventPriceSnapshot || ev.Snapshot["ETHUSDT"] != 3000.5 || ev.SnapshotTS != 1795770000001 {
		t.Fatalf("snapshot: %+v", ev)
	}

	liq := `{"type":"liquidation","data":{"id":2,"exchange":"okx","symbol":"ETHUSDT","side":"SHORT","price":"3000","qty":"1","value_usd":"3000","timestamp":1795770000002}}`
	ev, _ = parseEvent([]byte(liq))
	if ev.Type != EventLiquidation || ev.Liquidation.ID != 2 {
		t.Fatalf("liq: %+v", ev)
	}

	price := `{"type":"price","symbol":"BTCUSDT","price":95001,"ts":1795770000003}`
	ev, _ = parseEvent([]byte(price))
	if ev.Type != EventPrice || ev.Price.TS != 1795770000003 {
		t.Fatalf("price: %+v", ev)
	}

	// unknown frame types are skipped
	ev, err = parseEvent([]byte(`{"type":"mystery","data":{}}`))
	if err != nil || ev != nil {
		t.Fatalf("unknown frame: %v %+v", err, ev)
	}
}

func TestLiquidationKey(t *testing.T) {
	a := Liquidation{ID: 7, Exchange: "binance"}
	b := Liquidation{ID: 7, Exchange: "okx"}
	if a.Key() == b.Key() {
		t.Fatal("keys must differ by exchange")
	}
	c := Liquidation{Exchange: "binance", Symbol: "BTCUSDT", Side: "LONG", Price: "1", Qty: "1", Timestamp: 1}
	d := c
	if c.Key() != d.Key() {
		t.Fatal("identical prints must share a key")
	}
	d.Timestamp = 2
	if c.Key() == d.Key() {
		t.Fatal("keys must differ by timestamp")
	}
}
