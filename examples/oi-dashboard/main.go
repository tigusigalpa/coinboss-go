// Package main builds a small open-interest dashboard for one coin:
// per-exchange OI snapshot with 24h change, plus a total-OI sparkline
// over the last week.
package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"time"

	coinboss "github.com/tigusigalpa/coinboss-go"
)

func main() {
	coin := "BTC"

	client := coinboss.NewClient(coinboss.WithTimeout(15 * time.Second))
	defer func() { _ = client.Close() }()

	ctx := context.Background()

	// --- Snapshot: per-exchange OI, 24h change.
	sum, err := client.OpenInterest.GetSummary(ctx, &coinboss.OpenInterestSummaryParams{
		Coin: coin,
	})
	if err != nil {
		log.Fatalf("oi summary: %v", err)
	}

	fmt.Printf("=== %s open interest ===\n", coin)
	fmt.Printf("price %.2f | total OI $%.2fB | 24h %+.2f%% | %d venues\n\n",
		sum.Price, sum.TotalUSD/1e9, sum.TotalChangeH24Pct, sum.ExchangeCount)

	rows := sum.Data
	sort.Slice(rows, func(i, j int) bool { return rows[i].OIUSD > rows[j].OIUSD })
	fmt.Printf("%-12s %12s %8s %8s\n", "EXCHANGE", "OI (USD)", "SHARE", "24h Δ")
	for _, r := range rows {
		chg := "n/a"
		if r.ChangeH24Pct != nil {
			chg = fmt.Sprintf("%+.2f%%", *r.ChangeH24Pct)
		}
		fmt.Printf("%-12s %12.0f %7.1f%% %8s\n", r.Exchange, r.OIUSD, r.SharePct, chg)
	}

	// --- History: hourly total-OI buckets for a week, rendered as a
	// terminal sparkline.
	hist, err := client.OpenInterest.GetHistory(ctx, coin,
		&coinboss.OpenInterestHistoryParams{Hours: 168})
	if err != nil {
		log.Fatalf("oi history: %v", err)
	}
	if len(hist.Data) > 0 {
		fmt.Printf("\nlast %d hours:  %s\n", len(hist.Data), spark(hist))
	}
}

// spark renders hourly total_usd values as a unicode sparkline.
func spark(h *coinboss.OpenInterestHistoryResponse) string {
	bars := []rune("▁▂▃▄▅▆▇█")
	lo, hi := math.Inf(1), math.Inf(-1)
	for _, d := range h.Data {
		lo = math.Min(lo, d.TotalUSD)
		hi = math.Max(hi, d.TotalUSD)
	}
	span := hi - lo
	var b strings.Builder
	// ~2 chars per day x 7 days keeps the line readable.
	step := len(h.Data) / 48
	if step < 1 {
		step = 1
	}
	for i := 0; i < len(h.Data); i += step {
		lvl := 0
		if span > 0 {
			lvl = int((h.Data[i].TotalUSD - lo) / span * float64(len(bars)-1))
		}
		b.WriteRune(bars[lvl])
	}
	return b.String()
}
