package coinboss

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestFixturesDecode checks that the generated response types decode real
// API responses captured in testdata/ without errors.
func TestFixturesDecode(t *testing.T) {
	cases := []struct {
		file string
		v    any
	}{
		{"markets_coin-heatmap.json", &MarketsCoinHeatmapResponse{}},
		{"markets_coins-search.json", &MarketsSearchCoinsResponse{}},
		{"futures_sd-coin.json", &FuturesSDCoinBundleResponse{}},
		{"futures_derivatives-coins.json", &FuturesDerivativesCoinsResponse{}},
		{"oi_sd-oi.json", &SDOpenInterestResponse{}},
		{"oi_oi-summary.json", &OpenInterestSummaryResponse{}},
		{"funding_sd-funding.json", &SDFundingResponse{}},
		{"funding_history.json", &FundingHistoryResponse{}},
		{"funding_coin.json", &FundingCoinResponse{}},
		{"ls_sd-ls.json", &SDLongShortResponse{}},
		{"ls_coin.json", &LongShortCoinResponse{}},
		{"liq_feed.json", &LiquidationsFeedResponse{}},
		{"liq_overview.json", &LiquidationsOverviewResponse{}},
		{"liq_prints.json", &LiquidationsPrintsResponse{}},
		{"ob_sd-liquidity.json", &OrderBookSDLiquidityResponse{}},
		{"ob_sd-liquidity-rank.json", &OrderBookSDLiquidityRankResponse{}},
		{"basis_sd-basis.json", &SDBasisResponse{}},
		{"etf_sd-overview.json", &SDETFOverviewResponse{}},
		{"etf_overview.json", &ETFOverviewResponse{}},
		{"options_sd-overview.json", &SDOptionsOverviewResponse{}},
		{"cme_sd-overview.json", &SDCMEOverviewResponse{}},
		{"cme_cot.json", &CMECFTCCOTResponse{}},
		{"hl_whales.json", &HyperliquidWhalesResponse{}},
		{"hl_markets.json", &HyperliquidMarketsResponse{}},
		{"stocks_tradfi-overview.json", &StocksTradFiOverviewResponse{}},
		{"categories_list.json", &CategoriesListResponse{}},
		{"indices_fear-greed.json", &IndicesFearGreedResponse{}},
		{"onchain_halving.json", &OnChainHalvingResponse{}},
		{"agg_overview.json", &AggregatesMarketOverviewResponse{}},
		{"agg_stablecoins.json", &AggregatesStablecoinsListResponse{}},
		{"meta_health.json", &MetaHealthResponse{}},
		{"meta_status.json", &MetaStatusResponse{}},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join("testdata", tc.file))
			if err != nil {
				t.Fatalf("read fixture: %v", err)
			}
			if err := json.Unmarshal(body, tc.v); err != nil {
				t.Fatalf("decode %s: %v", tc.file, err)
			}
		})
	}
}

// TestFixtureSpotChecks verifies a few decoded values from real responses.
func TestFixtureSpotChecks(t *testing.T) {
	read := func(name string, v any) {
		body, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if err := json.Unmarshal(body, v); err != nil {
			t.Fatalf("decode %s: %v", name, err)
		}
	}

	var heat MarketsCoinHeatmapResponse
	read("markets_coin-heatmap.json", &heat)
	if len(heat.Data) == 0 || heat.Data[0].Coin == "" {
		t.Fatalf("heatmap empty: %+v", heat)
	}

	var hist FundingHistoryResponse
	read("funding_history.json", &hist)
	if hist.Base != "BTC" || len(hist.Data) == 0 {
		t.Fatalf("funding history: %+v", hist)
	}
	if hist.Data[0].HourTS == 0 {
		t.Fatal("hour_ts not decoded as UnixMillis")
	}

	var feed LiquidationsFeedResponse
	read("liq_feed.json", &feed)
	if len(feed.Data) == 0 {
		t.Fatal("empty feed")
	}
	if f, err := feed.Data[0].ValueUSD.Float(); err != nil || f <= 0 {
		t.Fatalf("value_usd decimal: %v %v", f, err)
	}

	var oi SDOpenInterestResponse
	read("oi_sd-oi.json", &oi)
	if oi.Coin != "BTC" {
		t.Fatalf("sd/oi coin: %+v", oi)
	}

	var health MetaHealthResponse
	read("meta_health.json", &health)
	if health.Status != "ok" || health.Time == 0 {
		t.Fatalf("health: %+v", health)
	}
}

// TestNullVsZero verifies that nullable fields decode null as nil pointers
// and absent fields stay nil, while measured zeros decode as non-nil.
func TestNullVsZero(t *testing.T) {
	var v struct {
		A *float64 `json:"a"`
		B *float64 `json:"b"`
		C *float64 `json:"c"`
	}
	if err := json.Unmarshal([]byte(`{"a":null,"b":0}`), &v); err != nil {
		t.Fatal(err)
	}
	if v.A != nil || v.C != nil {
		t.Fatal("null/absent must be nil")
	}
	if v.B == nil || *v.B != 0 {
		t.Fatal("measured zero must be a non-nil pointer to 0")
	}
}
