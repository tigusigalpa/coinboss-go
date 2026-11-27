//go:build integration

// Package coinboss integration tests hit the live CoinBoss API.
//
// Run with:
//
//	go test -tags=integration -run Integration -timeout 120s ./...
package coinboss

import (
	"context"
	"testing"
	"time"

	"github.com/tigusigalpa/coinboss-go/stream"
)

func liveClient(t *testing.T) *Client {
	c := NewClient(WithTimeout(20 * time.Second))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestIntegrationHealth verifies the no-envelope /api/health endpoint.
func TestIntegrationHealth(t *testing.T) {
	c := liveClient(t)
	var out struct {
		Status string     `json:"status"`
		Time   UnixMillis `json:"time"`
	}
	if err := c.get(context.Background(), "/api/health", nil, &out); err != nil {
		t.Fatal(err)
	}
	if out.Status != "ok" {
		t.Fatalf("status: %q", out.Status)
	}
}

// TestIntegrationFundingCoin hits a parametrized endpoint.
func TestIntegrationFundingCoin(t *testing.T) {
	c := liveClient(t)
	resp, err := c.Funding.GetFundingCoin(context.Background(), "BTC")
	if err != nil {
		t.Fatal(err)
	}
	if resp.Base != "BTC" || resp.ExchangeCount == 0 {
		t.Fatalf("bad funding coin response: %+v", resp)
	}
}

// TestIntegrationLiquidationsFeed hits the feed used by stream backfill.
func TestIntegrationLiquidationsFeed(t *testing.T) {
	c := liveClient(t)
	feed, err := c.Liquidations.GetFeed(context.Background(),
		&LiquidationsFeedParams{Range: "1h", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if feed.Range != "1h" {
		t.Fatalf("range: %q", feed.Range)
	}
	for _, l := range feed.Data {
		if l.Exchange == "" || l.Symbol == "" {
			t.Fatalf("empty fields in %+v", l)
		}
	}
}

// TestIntegrationErrorMapping verifies a 400 INVALID_PARAM maps to the
// typed error — a missing required param triggers it.
func TestIntegrationErrorMapping(t *testing.T) {
	c := liveClient(t)
	// funding/history requires ?base= — sending none should 400.
	var out map[string]any
	err := c.get(context.Background(), "/api/funding/history", nil, &out)
	if err == nil {
		t.Fatal("want error")
	}
	ae := AsAPIError(err)
	if ae == nil || !ae.IsInvalidParam() {
		t.Fatalf("want INVALID_PARAM, got %v", err)
	}
}

// TestIntegrationStream connects to the real WebSocket and waits for the
// history + snapshot frames.
func TestIntegrationStream(t *testing.T) {
	c := liveClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	events, err := c.Stream.Events(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for !(seen["history"] && seen["snapshot"]) {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatal("events closed early")
			}
			switch ev.Type {
			case stream.EventHistory:
				seen["history"] = true
			case stream.EventPriceSnapshot:
				seen["snapshot"] = true
			}
		case <-ctx.Done():
			t.Fatalf("timed out; seen=%v", seen)
		}
	}
}
