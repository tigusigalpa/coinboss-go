// Package main demonstrates the CoinBoss real-time liquidation feed:
// first a REST snapshot of the last hour, then the live WebSocket stream
// with automatic reconnect, gap backfill and dedup handled by the SDK.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	coinboss "github.com/tigusigalpa/coinboss-go"
)

func main() {
	client := coinboss.NewClient(
		coinboss.WithTimeout(15*time.Second),
		// optional: shorten reconnect backoff for demos
		coinboss.WithStreamReconnect(500*time.Millisecond, 10*time.Second),
	)
	defer client.Close()

	ctx := context.Background()

	// 1. REST snapshot — the last hour of liquidation prints, >= $100k.
	feed, err := client.Liquidations.GetFeed(ctx, &coinboss.LiquidationsFeedParams{
		Range: "1h",
		Min:   100_000,
		Limit: 10,
	})
	if err != nil {
		log.Fatalf("liquidation feed: %v", err)
	}
	fmt.Printf("=== Last hour: %d prints >= $100k (showing %d) ===\n\n", feed.Count, len(feed.Data))
	for _, l := range feed.Data {
		printLiq("REST", l.Exchange, l.Symbol, l.Side, string(l.ValueUSD), l.Timestamp)
	}

	// 2. Live stream — SubscribeLiquidations filters the mixed event
	// stream down to liquidation prints only (history burst + live).
	liqs, err := client.Stream.SubscribeLiquidations(ctx)
	if err != nil {
		log.Fatalf("stream: %v", err)
	}

	fmt.Println("\n=== Live liquidation stream (Ctrl+C to stop) ===")
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)

	for {
		select {
		case l, ok := <-liqs:
			if !ok {
				return // stream shut down
			}
			printLiq("LIVE", l.Exchange, l.Symbol, l.Side, string(l.ValueUSD), coinboss.UnixMillis(l.Timestamp))
		case <-sig:
			fmt.Println("\nbye.")
			return
		}
	}
}

func printLiq(tag, ex, sym, side, value string, ts coinboss.UnixMillis) {
	fmt.Printf("%s %-4s %-12s %-12s %-5s $%s  %s\n",
		ts.Time().Format("15:04:05"), tag, ex, sym, side, value, side)
}
