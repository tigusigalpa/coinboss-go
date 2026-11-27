package coinboss

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tigusigalpa/coinboss-go/stream"
)

// wsServer is a minimal RFC 6455 test server: performs handshakes on
// successive connections and lets the test write frames to the latest.
type wsServer struct {
	ln     net.Listener
	conn   net.Conn
	accept chan net.Conn
}

func newWSServer(t *testing.T) *wsServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &wsServer{ln: ln, accept: make(chan net.Conn, 8)}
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

func (s *wsServer) handshakeErr() error {
	var nc net.Conn
	select {
	case nc = <-s.accept:
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timeout waiting for ws connect")
	}
	br := bufio.NewReader(nc)
	req, err := http.ReadRequest(br)
	if err != nil {
		return fmt.Errorf("handshake read: %w", err)
	}
	sum := sha1.Sum([]byte(req.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	_, err = fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"+
		"Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
		base64.StdEncoding.EncodeToString(sum[:]))
	if err != nil {
		return err
	}
	s.conn = nc
	return nil
}

func (s *wsServer) handshake(t *testing.T) {
	if err := s.handshakeErr(); err != nil {
		t.Fatal(err)
	}
}

func (s *wsServer) send(t *testing.T, payload string) {
	n := len(payload)
	var hdr []byte
	switch {
	case n < 126:
		hdr = []byte{0x81, byte(n)}
	case n < 65536:
		hdr = []byte{0x81, 126, byte(n >> 8), byte(n)}
	default:
		hdr = []byte{0x81, 127}
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		hdr = append(hdr, ext[:]...)
	}
	if _, err := s.conn.Write(append(hdr, payload...)); err != nil {
		t.Fatalf("ws send: %v", err)
	}
}

func (s *wsServer) drop() { _ = s.conn.Close() }
func (s *wsServer) url() string {
	return "ws://" + s.ln.Addr().String() + "/ws"
}

func liqFrame(id int64, ts int64) string {
	return fmt.Sprintf(
		`{"id":%d,"exchange":"binance","symbol":"BTCUSDT","side":"LONG","price":"95000","qty":"0.1","value_usd":"9500","timestamp":%d}`,
		id, ts)
}

// TestStreamReconnectBackfill exercises the full supervisor: connect,
// receive history+snapshot+live frames, drop the connection, reconnect,
// backfill the gap through the REST feed, dedup against the new history
// frame, and keep streaming.
func TestStreamReconnectBackfill(t *testing.T) {
	srv := newWSServer(t)

	// REST stub: the backfill feed returns print #3 (the gap between the
	// drop after #2 and the reconnect history).
	rest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/liquidations/feed" {
			_, _ = w.Write([]byte(`{"success":true,"range":"1h","count":1,"data":[` + liqFrame(3, 3000) + `]}`))
			return
		}
		_, _ = w.Write([]byte(`{"success":false,"code":"NOT_FOUND"}`))
	}))
	defer rest.Close()

	c := NewClient(
		WithBaseURL(rest.URL),
		WithRateLimit(0, 0),
		WithStreamURL(srv.url()),
		WithStreamReconnect(5*time.Millisecond, 20*time.Millisecond),
	)
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Events connects synchronously — perform the server handshake in the
	// background.
	hsDone := make(chan error, 1)
	go func() { hsDone <- srv.handshakeErr() }()
	events, err := c.Stream.Events(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-hsDone; err != nil {
		t.Fatal(err)
	}

	// --- connection 1: history #1, snapshot, live #2, then drop
	srv.send(t, `{"type":"history","data":[`+liqFrame(1, 1000)+`]}`)
	srv.send(t, `{"type":"price_snapshot","data":{"BTCUSDT":95000},"ts":1500}`)
	srv.send(t, `{"type":"liquidation","data":`+liqFrame(2, 2000)+`}`)

	// let events #1,#2 flow, then sever the connection
	time.Sleep(100 * time.Millisecond)
	srv.drop()

	// --- connection 2: history overlaps (#2,#3), live #4
	srv.handshake(t) // client reconnected
	srv.send(t, `{"type":"history","data":[`+liqFrame(2, 2000)+`,`+liqFrame(3, 3000)+`]}`)
	srv.send(t, `{"type":"liquidation","data":`+liqFrame(4, 4000)+`}`)

	got := map[int64]int{}
	backfill := 0
	deadline := time.After(8 * time.Second)
	for len(got) < 4 {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatalf("events channel closed; got=%v", got)
			}
			switch ev.Type {
			case stream.EventBackfill:
				backfill++
				got[ev.Liquidation.ID]++
			case stream.EventLiquidation:
				got[ev.Liquidation.ID]++
			case stream.EventHistory:
				for _, l := range ev.Liquidations {
					got[l.ID]++
				}
			}
		case <-deadline:
			t.Fatalf("timed out; got=%v", got)
		}
	}

	for id, n := range got {
		if n != 1 {
			t.Fatalf("print %d delivered %d times (dup leak)", id, n)
		}
	}
	if backfill != 1 {
		t.Fatalf("want 1 backfilled print, got %d", backfill)
	}
}

// TestStreamSubscribeLiquidations checks the filtered helper channel.
func TestStreamSubscribeLiquidations(t *testing.T) {
	srv := newWSServer(t)
	c := NewClient(WithStreamURL(srv.url()),
		WithStreamReconnect(5*time.Millisecond, 20*time.Millisecond))
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hsDone := make(chan error, 1)
	go func() { hsDone <- srv.handshakeErr() }()
	liqs, err := c.Stream.SubscribeLiquidations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-hsDone; err != nil {
		t.Fatal(err)
	}
	srv.send(t, `{"type":"history","data":[`+liqFrame(1, 1000)+`]}`)
	srv.send(t, `{"type":"liquidation","data":`+liqFrame(2, 2000)+`}`)

	got := 0
	for got < 2 {
		select {
		case l := <-liqs:
			got++
			_ = l
		case <-ctx.Done():
			t.Fatalf("timed out after %d prints", got)
		}
	}
	cancel()
	select {
	case _, ok := <-liqs:
		if ok {
			t.Fatal("unexpected liquidation after cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("idle subscription stayed open after cancellation")
	}
}

func TestStreamBackfillUsesFreshFeed(t *testing.T) {
	calls := 0
	c := NewClient(WithCache(time.Minute), WithHTTPClient(&http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path != "/api/liquidations/feed" || req.URL.Query().Get("limit") != "1000" {
				t.Fatalf("unexpected request: %s", req.URL)
			}
			calls++
			rows := liqFrame(1, 1000)
			if calls > 1 {
				rows += "," + liqFrame(3, 2000) + "," + liqFrame(2, 1000)
			}
			return stubResponse(http.StatusOK, `{"success":true,"data":[`+rows+`]}`), nil
		}),
	}))
	t.Cleanup(func() { _ = c.Close() })
	info := CallInfo{}
	ctx := ContextWithCallInfo(context.Background(), &info)
	_, err := c.Liquidations.GetFeed(ctx, &LiquidationsFeedParams{Range: "1h", Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	info.RequestID = "original-request"
	out := make(chan stream.Event, 4)
	sup := newSupervisor(c.Stream, out)
	sup.emit(ctx, &stream.Event{Type: stream.EventLiquidation, Liquidation: &stream.Liquidation{
		Exchange: "binance", ID: 1, Timestamp: 1000,
	}})
	<-out
	sup.backfill(ctx)
	if calls != 2 || len(out) != 2 || info.RequestID != "original-request" {
		t.Fatalf("backfill requests=%d events=%d info=%+v", calls, len(out), info)
	}
	for _, id := range []int64{2, 3} {
		event := <-out
		if event.Type != stream.EventBackfill || event.Liquidation.ID != id {
			t.Fatalf("wanted backfilled ID %d, got %+v", id, event)
		}
	}
}
