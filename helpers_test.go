package coinboss

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// TestUnixMillis covers the millisecond-timestamp helpers.
func TestUnixMillis(t *testing.T) {
	ts := UnixMillis(1700000000000)
	if ts.Time().UnixMilli() != 1700000000000 {
		t.Fatalf("Time roundtrip: %v", ts.Time())
	}
	if ts.String() != ts.Time().Format(time.RFC3339) {
		t.Fatalf("String: %s", ts.String())
	}
	b, err := ts.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "1700000000000" {
		t.Fatalf("MarshalJSON: %s", b)
	}
	var u UnixMillis
	if err := json.Unmarshal([]byte("1700000000123"), &u); err != nil {
		t.Fatal(err)
	}
	if int64(u) != 1700000000123 {
		t.Fatalf("UnmarshalJSON: %d", u)
	}
	if err := json.Unmarshal([]byte(`"x"`), &u); err == nil {
		t.Fatal("want error for string JSON")
	}
}

// TestDecimal covers Decimal conversions and JSON behavior.
func TestDecimal(t *testing.T) {
	d := Decimal("1234.5")
	if f, err := d.Float(); err != nil || f != 1234.5 {
		t.Fatalf("Float: %v %v", f, err)
	}
	if r, err := d.Rat(); err != nil || r.FloatString(1) != "1234.5" {
		t.Fatalf("Rat: %v %v", r, err)
	}
	if d.String() != "1234.5" {
		t.Fatalf("String: %s", d.String())
	}
	if Decimal("").IsZero() != true || Decimal("0").IsZero() != true {
		t.Fatal("IsZero should be true for empty and \"0\"")
	}
	if Decimal("0.5").IsZero() {
		t.Fatal("IsZero false-positive on 0.5")
	}
	if _, err := Decimal("garbage").Rat(); err == nil {
		t.Fatal("Rat should error on garbage")
	}
	b, err := d.MarshalJSON()
	if err != nil || string(b) != `"1234.5"` {
		t.Fatalf("MarshalJSON: %s %v", b, err)
	}
	var out Decimal
	if err := json.Unmarshal([]byte(`"42.25"`), &out); err != nil || out != "42.25" {
		t.Fatalf("UnmarshalJSON: %v %v", out, err)
	}
	if err := json.Unmarshal([]byte("42"), &out); err != nil || out != "42" {
		t.Fatalf("UnmarshalJSON number: %v %v", out, err)
	}
	var out2 Decimal = "keep"
	if err := json.Unmarshal([]byte("null"), &out2); err != nil || out2 != "keep" {
		t.Fatalf("UnmarshalJSON null should leave value: %q %v", out2, err)
	}
}

// TestOptionCoverage exercises the option helpers not touched elsewhere.
func TestOptionCoverage(t *testing.T) {
	c := NewClient(
		WithHTTPClient(&http.Client{}),
		WithTimeout(3*time.Second),
		WithStreamBackfill(false),
	)
	defer func() { _ = c.Close() }()
	if c.httpClient.Timeout != 3*time.Second {
		t.Fatalf("timeout: %v", c.httpClient.Timeout)
	}
	if c.streamCfg.backfill {
		t.Fatal("backfill should be disabled")
	}
	if c.httpClient == http.DefaultClient {
		t.Fatal("custom http client not installed")
	}
}

// TestSubscribePricesStreams covers the price-tick filter channel.
func TestSubscribePricesStreams(t *testing.T) {
	srv := newWSServer(t)
	c := NewClient(WithStreamURL(srv.url()),
		WithStreamReconnect(5*time.Millisecond, 20*time.Millisecond))
	defer func() { _ = c.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hsDone := make(chan error, 1)
	go func() { hsDone <- srv.handshakeErr() }()
	prices, err := c.Stream.SubscribePrices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-hsDone; err != nil {
		t.Fatal(err)
	}
	srv.send(t, `{"type":"price","symbol":"BTCUSDT","price":95000,"ts":1500}`)

	select {
	case p := <-prices:
		if p.Symbol != "BTCUSDT" {
			t.Fatalf("symbol: %s", p.Symbol)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for price tick")
	}
}

// TestHealthAbsentSuccess verifies /api/health-style bodies (no success
// field) pass the envelope check — real health output.
func TestHealthAbsentSuccess(t *testing.T) {
	var got bool
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		got = true
		_, _ = w.Write([]byte(`{"status":"ok","time":1700000000000}`))
	})
	c := testClient(t, ts)
	var out struct {
		Status string     `json:"status"`
		Time   UnixMillis `json:"time"`
	}
	if err := c.get(context.Background(), "/api/health", nil, &out); err != nil {
		t.Fatal(err)
	}
	if !got || out.Status != "ok" {
		t.Fatalf("health decode: %v %v", got, out)
	}
}
