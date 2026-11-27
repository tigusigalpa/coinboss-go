package coinboss

import (
	"context"
	"math/rand"
	"sort"
	"time"

	"github.com/tigusigalpa/coinboss-go/stream"
)

// StreamService supervises the CoinBoss WebSocket stream: connect,
// reconnect with exponential backoff, HTTP backfill of the gap after a
// drop, and deduplication across the history frame, backfill and live
// frames.
//
// The stream is push-only: on connect the server sends a "history" frame
// with recent liquidation prints and a "price_snapshot" frame, then live
// "liquidation" and "price" frames.
type StreamService struct{ client *Client }

func newStreamService(c *Client) *StreamService { return &StreamService{client: c} }

// Events opens a supervised stream and returns a channel of stream.Event
// values — a tagged union keyed by Event.Type.
//
// The channel delivers history, price snapshots and live updates in server
// order. After reconnecting, it first delivers any liquidation prints
// recovered by REST backfill. Cancelling ctx closes the subscription.
// Call Events again for an independent stream.
//
// Drain the channel promptly. A slow consumer blocks the read loop.
func (s *StreamService) Events(ctx context.Context) (<-chan stream.Event, error) {
	out := make(chan stream.Event, 256)
	sup := newSupervisor(s, out)
	conn, err := sup.stream.Connect(ctx)
	if err != nil {
		return nil, err
	}
	go sup.run(ctx, conn)
	return out, nil
}

// SubscribeLiquidations returns a channel receiving every liquidation
// print from history, live events and best-effort backfill. Backfilled
// prints are sorted by timestamp. Cancel ctx to stop the subscription.
func (s *StreamService) SubscribeLiquidations(ctx context.Context) (<-chan stream.Liquidation, error) {
	events, err := s.Events(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan stream.Liquidation, 256)
	go func() {
		defer close(out)
		for ev := range events {
			switch ev.Type {
			case stream.EventLiquidation, stream.EventBackfill:
				if ev.Liquidation != nil && !sendStreamValue(ctx, out, *ev.Liquidation) {
					return
				}
			case stream.EventHistory:
				for _, l := range ev.Liquidations {
					if !sendStreamValue(ctx, out, l) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}

// SubscribePrices returns a channel receiving every futures price update.
// The connect-time snapshot is not replayed here; use Events if you need
// it. Cancel ctx to stop the subscription.
func (s *StreamService) SubscribePrices(ctx context.Context) (<-chan stream.PriceTick, error) {
	events, err := s.Events(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan stream.PriceTick, 256)
	go func() {
		defer close(out)
		for ev := range events {
			if ev.Type == stream.EventPrice && ev.Price != nil && !sendStreamValue(ctx, out, *ev.Price) {
				return
			}
		}
	}()
	return out, nil
}

// supervisor owns one stream session: connection lifecycle, dedup and
// gap backfill.
type supervisor struct {
	svc    *StreamService
	out    chan stream.Event
	stream *stream.Client
	seen   *dedupSet
	lastTS int64 // max liquidation timestamp emitted
}

type dedupSet struct {
	cap   int
	items map[string]struct{}
	order []string
}

func newDedupSet(capacity int) *dedupSet {
	return &dedupSet{cap: capacity, items: make(map[string]struct{})}
}

func (d *dedupSet) seen(key string) bool {
	if _, ok := d.items[key]; ok {
		return true
	}
	d.items[key] = struct{}{}
	d.order = append(d.order, key)
	if len(d.order) > d.cap {
		delete(d.items, d.order[0])
		d.order = d.order[1:]
	}
	return false
}

func newSupervisor(svc *StreamService, out chan stream.Event) *supervisor {
	cfg := svc.client.streamCfg
	return &supervisor{
		svc:    svc,
		out:    out,
		stream: stream.New(stream.WithURL(cfg.url)),
		seen:   newDedupSet(8192),
	}
}

func (s *supervisor) run(ctx context.Context, conn *stream.Conn) {
	defer close(s.out)
	cfg := s.svc.client.streamCfg
	minDelay := min(cfg.minDelay, cfg.maxDelay)
	delay := minDelay
	for conn != nil {
		if s.readEvents(ctx, conn) {
			delay = minDelay
		}
		conn = nil
		for conn == nil && ctx.Err() == nil {
			pause := delay + min(jitterD(delay), cfg.maxDelay-delay)
			if sleep(ctx, pause) != nil {
				return
			}
			conn, _ = s.stream.Connect(ctx)
			delay += min(delay, cfg.maxDelay-delay)
		}
	}
}

func (s *supervisor) readEvents(ctx context.Context, conn *stream.Conn) (received bool) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer func() {
		stop()
		_ = conn.Close()
	}()
	if s.svc.client.streamCfg.backfill && s.lastTS > 0 {
		s.backfill(ctx)
	}
	for ctx.Err() == nil {
		ev, err := conn.Next()
		if err != nil {
			break
		}
		received = true
		s.emit(ctx, ev)
	}
	return received
}

// emit forwards one parsed event to the consumer, deduplicating
// liquidation prints across history/backfill/live.
func (s *supervisor) emit(ctx context.Context, ev *stream.Event) {
	switch ev.Type {
	case stream.EventLiquidation:
		if ev.Liquidation == nil {
			return
		}
		if s.seen.seen(ev.Liquidation.Key()) {
			return
		}
		if ev.Liquidation.Timestamp > s.lastTS {
			s.lastTS = ev.Liquidation.Timestamp
		}
	case stream.EventHistory:
		kept := ev.Liquidations[:0]
		for i := range ev.Liquidations {
			l := ev.Liquidations[i]
			if s.seen.seen(l.Key()) {
				continue
			}
			kept = append(kept, l)
			if l.Timestamp > s.lastTS {
				s.lastTS = l.Timestamp
			}
		}
		ev.Liquidations = kept
	}
	sendStreamValue(ctx, s.out, *ev)
}

// backfill fetches missed liquidation prints through the REST feed after
// a reconnect and emits them in timestamp order before newer frames.
func (s *supervisor) backfill(ctx context.Context) {
	// Backfill bypasses the local cache and does not share caller metadata.
	ctx = context.WithValue(ContextWithCallInfo(ctx, nil), bypassCacheKey{}, true)
	resp, err := s.svc.client.Liquidations.GetFeed(ctx,
		&LiquidationsFeedParams{Range: "1h", Limit: 1000})
	if err != nil || resp == nil {
		return // best-effort; live frames continue regardless
	}
	rows := make([]stream.Liquidation, 0, len(resp.Data))
	for _, r := range resp.Data {
		l := stream.Liquidation{
			ID:        r.ID,
			Exchange:  r.Exchange,
			Symbol:    r.Symbol,
			Side:      r.Side,
			Price:     stream.Decimal(r.Price),
			Qty:       stream.Decimal(r.Qty),
			ValueUSD:  stream.Decimal(r.ValueUSD),
			Timestamp: int64(r.Timestamp),
		}
		if l.Timestamp >= s.lastTS && !s.seen.seen(l.Key()) {
			rows = append(rows, l)
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Timestamp < rows[j].Timestamp })
	for i := range rows {
		if rows[i].Timestamp > s.lastTS {
			s.lastTS = rows[i].Timestamp
		}
		if !sendStreamValue(ctx, s.out, stream.Event{Type: stream.EventBackfill, Liquidation: &rows[i]}) {
			return
		}
	}
}

func sendStreamValue[T any](ctx context.Context, out chan<- T, value T) bool {
	select {
	case <-ctx.Done():
		return false
	case out <- value:
		return true
	}
}

func jitterD(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Float64() * float64(d) * 0.5)
}
