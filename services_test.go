package coinboss

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
)

// TestGeneratedMethodsURLRequest verifies URL path building and query
// encoding for generated methods.
func TestGeneratedMethodsURLRequest(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	})
	c := testClient(t, ts)
	ctx := context.Background()

	cases := []struct {
		name     string
		call     func() error
		wantPath string
		wantQ    map[string]string
	}{
		{
			"funding history",
			func() error {
				_, err := c.Funding.GetFundingHistory(ctx, "BTC",
					&FundingHistoryParams{Exchange: "binance", Hours: 24})
				return err
			},
			"/api/funding/history",
			map[string]string{"base": "BTC", "exchange": "binance", "hours": "24"},
		},
		{
			"funding coin",
			func() error {
				_, err := c.Funding.GetFundingCoin(ctx, "ETH")
				return err
			},
			"/api/funding/coin",
			map[string]string{"base": "ETH"},
		},
		{
			"path param endpoint",
			func() error {
				_, err := c.Futures.GetMACD(ctx, "BTC")
				return err
			},
			"/api/indicators/ta/macd/BTC",
			nil,
		},
		{
			"multi path params",
			func() error {
				_, err := c.OnChain.GetBrowserTx(ctx, "eth", "0xabc")
				return err
			},
			"/api/browser/eth/tx/0xabc",
			nil,
		},
		{
			"etf fund",
			func() error {
				_, err := c.ETF.GetFund(ctx, "IBIT")
				return err
			},
			"/api/etf/fund/IBIT",
			nil,
		},
		{
			"no params",
			func() error {
				_, err := c.Liquidations.GetOverview(ctx)
				return err
			},
			"/api/liquidations/overview",
			nil,
		},
	}
	for _, tc := range cases {
		if err := tc.call(); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		path, query := ts.lastRequest()
		if path != tc.wantPath {
			t.Fatalf("%s: path=%q want %q", tc.name, path, tc.wantPath)
		}
		for k, v := range tc.wantQ {
			if got := query.Get(k); got != v {
				t.Fatalf("%s: q[%s]=%q want %q (full: %v)", tc.name, k, got, v, query)
			}
		}
	}
}

// TestRequiredParamValidation verifies client-side validation fires before
// any HTTP request.
func TestRequiredParamValidation(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	})
	c := testClient(t, ts)
	ctx := context.Background()

	if _, err := c.Funding.GetFundingCoin(ctx, ""); err == nil {
		t.Fatal("want error for empty base")
	}
	if _, err := c.Futures.GetMACD(ctx, ""); err == nil {
		t.Fatal("want error for empty coin")
	}
	if got := atomic.LoadInt32(&ts.requests); got != 0 {
		t.Fatalf("validation must fire before HTTP; requests=%d", got)
	}
}

// TestServiceCoverage asserts all category services are wired on Client.
func TestServiceCoverage(t *testing.T) {
	c := testClient(t, newTestServer(t, func(w http.ResponseWriter, r *http.Request) {}))
	services := map[string]any{
		"Markets": c.Markets, "Futures": c.Futures, "OpenInterest": c.OpenInterest,
		"Funding": c.Funding, "LongShort": c.LongShort, "Liquidations": c.Liquidations,
		"LiquidationModels": c.LiquidationModels, "OrderBook": c.OrderBook,
		"Basis": c.Basis, "Exchanges": c.Exchanges, "ETF": c.ETF,
		"Options": c.Options, "CME": c.CME, "Hyperliquid": c.Hyperliquid,
		"Stocks": c.Stocks, "Categories": c.Categories, "Indices": c.Indices,
		"OnChain": c.OnChain, "Aggregates": c.Aggregates, "Meta": c.Meta,
		"Stream": c.Stream,
	}
	for name, svc := range services {
		if svc == nil {
			t.Fatalf("service %s is nil", name)
		}
	}
}

// TestPathParamEscaping verifies path args are URL-escaped.
func TestPathParamEscaping(t *testing.T) {
	ts := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"success":true}`))
	})
	c := testClient(t, ts)
	if _, err := c.OnChain.GetBrowserBlock(context.Background(), "eth", "weird/value"); err != nil {
		t.Fatal(err)
	}
	if path, _ := ts.lastRequest(); path != "/api/browser/eth/block/weird%2Fvalue" {
		t.Fatalf("path escaping: %q", path)
	}
}
