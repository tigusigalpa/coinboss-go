// Package stream provides a client for the CoinBoss real-time WebSocket
// stream (wss://www.coinboss.com/ws).
//
// The stream is push-only: on connect the server sends one "history" frame
// with recent liquidation prints and one "price_snapshot" frame, then live
// "liquidation" and "price" frames. There is no subscribe message.
//
// The package is built entirely on the Go standard library — the SDK's
// zero-dependency guarantee also covers the WebSocket transport, which
// implements just enough of RFC 6455 (client handshake, masked control
// frames, frame reassembly) to consume the push-only feed.
package stream

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// EventType identifies the kind of a stream Event.
type EventType string

const (
	// EventHistory is the initial burst of recent liquidation prints sent
	// once per connection (frame type "history").
	EventHistory EventType = "history"
	// EventPriceSnapshot is the initial price map sent once per
	// connection (frame type "price_snapshot").
	EventPriceSnapshot EventType = "price_snapshot"
	// EventLiquidation is a single liquidation print (frame type
	// "liquidation").
	EventLiquidation EventType = "liquidation"
	// EventPrice is a single futures price update (frame type "price").
	EventPrice EventType = "price"
	// EventBackfill marks liquidation prints recovered through the REST
	// feed after a reconnect — they close the gap between the last frame
	// seen before the drop and the first frame after.
	EventBackfill EventType = "backfill"
	// EventError reports a non-fatal stream error.
	EventError EventType = "error"
)

// Liquidation is one liquidation print, shared by the live "liquidation"
// frame, the connect-time "history" frame and the REST backfill feed.
//
// Price, Qty and ValueUSD keep their decimal-string form to preserve
// precision; use Float() to convert.
type Liquidation struct {
	// ID is the exchange-side print id when provided.
	ID int64 `json:"id"`
	// Exchange id (lower case, e.g. "binance").
	Exchange string `json:"exchange"`
	// Symbol is the contract symbol (e.g. "BTCUSDT").
	Symbol string `json:"symbol"`
	// Side is the liquidated side ("LONG" / "SHORT").
	Side string `json:"side"`
	// Price of the liquidation print.
	Price Decimal `json:"price"`
	// Qty is the quantity in base units when provided.
	Qty Decimal `json:"qty"`
	// ValueUSD is the USD notional of the print.
	ValueUSD Decimal `json:"value_usd"`
	// Timestamp is the print time, Unix epoch milliseconds.
	Timestamp int64 `json:"timestamp"`
	// CoinBase is the base coin symbol when provided.
	CoinBase string `json:"coin_base"`
}

// Decimal is a decimal number received as a JSON string or number.
type Decimal string

func (d Decimal) String() string { return string(d) }

// Float parses the decimal into a float64.
func (d Decimal) Float() (float64, error) { return strconv.ParseFloat(string(d), 64) }

// UnmarshalJSON accepts both "123.45" and 123.45.
func (d *Decimal) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "null" {
		return nil
	}
	s = strings.Trim(s, `"`)
	*d = Decimal(s)
	return nil
}

// MarshalJSON emits the decimal as a JSON string.
func (d Decimal) MarshalJSON() ([]byte, error) { return json.Marshal(string(d)) }

// PriceTick is one futures price update (frame type "price").
type PriceTick struct {
	// Symbol is the contract symbol (e.g. "BTCUSDT").
	Symbol string `json:"symbol"`
	// Price is the latest price.
	Price float64 `json:"price"`
	// TS is the update time, Unix epoch milliseconds.
	TS int64 `json:"ts"`
}

// Event is the tagged union delivered on the Events channel. Exactly one
// of the typed fields is populated, indicated by Type.
type Event struct {
	Type EventType
	// Liquidation is set for EventLiquidation and EventBackfill.
	Liquidation *Liquidation
	// Liquidations is set for EventHistory (the connect-time burst).
	Liquidations []Liquidation
	// Price is set for EventPrice.
	Price *PriceTick
	// Snapshot is set for EventPriceSnapshot: symbol -> price.
	Snapshot map[string]float64
	// SnapshotTS is the timestamp of the snapshot frame (Unix ms).
	SnapshotTS int64
	// Err is set for EventError.
	Err error
}

// wireFrame is the raw on-the-wire frame shape.
type wireFrame struct {
	Type   string          `json:"type"`
	Data   json.RawMessage `json:"data"`
	Symbol string          `json:"symbol"`
	Price  float64         `json:"price"`
	TS     int64           `json:"ts"`
}

// parseEvent decodes one raw frame into an Event. Unknown frame types are
// skipped (returned as a nil *Event).
func parseEvent(raw []byte) (*Event, error) {
	var f wireFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("coinboss stream: bad frame: %w", err)
	}
	switch f.Type {
	case "history":
		var liqs []Liquidation
		if err := json.Unmarshal(f.Data, &liqs); err != nil {
			return nil, fmt.Errorf("coinboss stream: bad history frame: %w", err)
		}
		return &Event{Type: EventHistory, Liquidations: liqs}, nil
	case "price_snapshot":
		var snap map[string]float64
		if err := json.Unmarshal(f.Data, &snap); err != nil {
			return nil, fmt.Errorf("coinboss stream: bad snapshot frame: %w", err)
		}
		return &Event{Type: EventPriceSnapshot, Snapshot: snap, SnapshotTS: f.TS}, nil
	case "liquidation":
		var liq Liquidation
		if err := json.Unmarshal(f.Data, &liq); err != nil {
			return nil, fmt.Errorf("coinboss stream: bad liquidation frame: %w", err)
		}
		return &Event{Type: EventLiquidation, Liquidation: &liq}, nil
	case "price":
		return &Event{Type: EventPrice, Price: &PriceTick{
			Symbol: f.Symbol, Price: f.Price, TS: f.TS,
		}}, nil
	}
	return nil, nil
}

// Key returns a deduplication key for a liquidation print — the
// exchange-side id when present, otherwise a composite of the print
// fields.
func (l Liquidation) Key() string {
	if l.ID != 0 {
		return fmt.Sprintf("%s:%d", l.Exchange, l.ID)
	}
	return strings.Join([]string{
		l.Exchange, l.Symbol, l.Side, string(l.Price), string(l.Qty),
		strconv.FormatInt(l.Timestamp, 10),
	}, "|")
}

// dedup is a bounded set of recently seen liquidation keys used to drop
// duplicates between the history frame, backfill and live frames.
