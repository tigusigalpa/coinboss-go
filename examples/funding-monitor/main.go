// Package main demonstrates a funding-rate monitor built on the
// coinboss-go SDK: it fetches the market-wide funding list, prints the
// coins with the most extreme average rates, and shows the per-exchange
// detail for the top coin.
package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"sort"
	"time"

	coinboss "github.com/tigusigalpa/coinboss-go"
)

func main() {
	client := coinboss.NewClient(
		coinboss.WithTimeout(15*time.Second),
		coinboss.WithCache(10*time.Second), // server TTL on this endpoint is 30s
	)
	defer func() { _ = client.Close() }()

	ctx := context.Background()

	resp, err := client.Funding.GetMarketFunding(ctx, &coinboss.MarketFundingParams{
		Limit: 100,
	})
	if err != nil {
		log.Fatalf("market funding: %v", err)
	}

	rows := resp.Data
	sort.Slice(rows, func(i, j int) bool {
		return math.Abs(rows[i].RateAvg) > math.Abs(rows[j].RateAvg)
	})

	fmt.Printf("=== Funding monitor (as of %s) ===\n\n", resp.Now.Time().Format(time.RFC822))
	fmt.Printf("%-8s %10s %6s\n", "COIN", "AVG RATE", "VENUES")
	top := rows
	if len(top) > 15 {
		top = top[:15]
	}
	for _, r := range top {
		fmt.Printf("%-8s %9.4f%% %6d\n", r.Coin, r.RateAvg*100, r.ExCount)
	}

	if len(top) == 0 {
		return
	}

	coin := top[0].Coin
	detail, err := client.Funding.GetFundingCoin(ctx, coin)
	if err != nil {
		log.Fatalf("funding coin %s: %v", coin, err)
	}

	fmt.Printf("\n--- %s per-exchange funding ---\n", coin)
	fmt.Printf("avg %.4f%% | OI-weighted %.4f%% | vol-weighted %.4f%% | price %.2f\n",
		detail.Avg*100, detail.OIWeighted*100, detail.VolWeighted*100, detail.Price)
	fmt.Printf("next funding: %s\n", detail.NextFundingTime.Time().Format(time.RFC822))
}
