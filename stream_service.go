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
// The channel delivers, in order: the connect-time price snapshot, the
// history burst, any backfilled prints (EventBackfill) after reconnects,
// and live liquidation/price events. The channel is closed when ctx is
// cancelled. A single connection serves one Events call; call it again
// for an independent stream.
//
// The consumer must drain the channel promptly — the stream never drops
// events, so a slow consumer applies backpressure to the read loop.
func (s *StreamService) Events(ctx context.Context) (<-chan stream.Event, error) {
	out := make(chan stream.Event, 256)
	sup := newSupervisor(s, out)
	if err := sup.start(ctx); err != nil {
		close(out)
		return nil, err
	}
	go sup.run(ctx)
	return out, nil
}

// SubscribeLiquidations returns a channel receiving every liquidation
// print (live, history and backfilled), in timestamp order across a
// reconnect boundary.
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
				if ev.Liquidation != nil {
					out <- *ev.Liquidation
				}
			case stream.EventHistory:
				for _, l := range ev.Liquidations {
					out <- l
				}
			}
		}
	}()
	return out, nil
}

// SubscribePrices returns a channel receiving every futures price update.
// The connect-time snapshot is not replayed here; use Events if you need
// it.
func (s *StreamService) SubscribePrices(ctx context.Context) (<-chan stream.PriceTick, error) {
	events, err := s.Events(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan stream.PriceTick, 256)
	go func() {
		defer close(out)
		for ev := range events {
			if ev.Type == stream.EventPrice && ev.Price != nil {
				out <- *ev.Price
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
	conn   *stream.Conn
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
		svc: svc,
		out: out,
		stream: stream.New(
			stream.WithURL(cfg.url),
			stream.WithHandshakeTimeout(10*time.Second),
		),
		seen: newDedupSet(8192),
	}
}

// start establishes the first connection so Events can fail fast on
// dial errors instead of returning a dead channel.
func (s *supervisor) start(ctx context.Context) error {
	conn, err := s.stream.Connect(ctx)
	if err != nil {
		return err
	}
	s.conn = conn
	return nil
}

func (s *supervisor) run(ctx context.Context) {
	defer close(s.out)
	cfg := s.svc.client.streamCfg
	conn := s.conn
	delay := cfg.minDelay

	for {
		if ctx.Err() != nil {
			conn.Close()
			return
		}
		ev, err := conn.Next()
		if err != nil {
			conn.Close()
			// reconnect with backoff + jitter
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay + jitterD(delay)):
			}
			delay *= 2
			if delay > cfg.maxDelay {
				delay = cfg.maxDelay
			}
			nc, err := s.stream.Connect(ctx)
			if err != nil {
				continue
			}
			conn = nc
			delay = cfg.minDelay
			if cfg.backfill {
				s.backfill(ctx)
			}
			continue
		}

		delay = cfg.minDelay
		s.emit(ctx, ev)
	}
}

// emit forwards one parsed event to the consumer, deduplicating
// liquidation prints across history/backfill/live.
func (s *supervisor) emit(ctx context.Context, ev *stream.Event) {
	switch ev.Type {
	case stream.EventLiquidation:
		if ev.Liquidation == nil {
			return
		}
		if s.seen.seen(liqKey(ev.Liquidation)) {
			return
		}
		if ev.Liquidation.Timestamp > s.lastTS {
			s.lastTS = ev.Liquidation.Timestamp
		}
	case stream.EventHistory:
		kept := ev.Liquidations[:0]
		for i := range ev.Liquidations {
			l := ev.Liquidations[i]
			if s.seen.seen(liqKey(&l)) {
				continue
			}
			kept = append(kept, l)
			if l.Timestamp > s.lastTS {
				s.lastTS = l.Timestamp
			}
		}
		ev.Liquidations = kept
	}
	select {
	case s.out <- *ev:
	case <-ctx.Done():
	}
}

// backfill fetches missed liquidation prints through the REST feed after
// a reconnect and emits them in timestamp order before newer frames.
func (s *supervisor) backfill(ctx context.Context) {
	if s.lastTS <= 0 {
		return
	}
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
		if l.Timestamp > s.lastTS && !s.seen.seen(liqKey(&l)) {
			rows = append(rows, l)
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Timestamp < rows[j].Timestamp })
	for i := range rows {
		if rows[i].Timestamp > s.lastTS {
			s.lastTS = rows[i].Timestamp
		}
		select {
		case s.out <- stream.Event{Type: stream.EventBackfill, Liquidation: &rows[i]}:
		case <-ctx.Done():
			return
		}
	}
}

func liqKey(l *stream.Liquidation) string {
	return l.Key()
}

func jitterD(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(rand.Float64() * float64(d) * 0.5)
}
