package coinboss

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"time"
)

// UnixMillis is a Unix epoch timestamp in milliseconds UTC — the timestamp
// convention used throughout the CoinBoss API (observed_at, received_at,
// fetched_at, hourly/daily buckets, ...).
//
// The zero value means "no timestamp". Nullable timestamp fields are
// *UnixMillis: a nil pointer means the API returned null or omitted the
// field, while a non-nil pointer to 0 is a measured epoch zero.
type UnixMillis int64

// Time converts the timestamp to time.Time in UTC.
func (t UnixMillis) Time() time.Time { return time.UnixMilli(int64(t)).UTC() }

// String returns the RFC 3339 UTC representation.
func (t UnixMillis) String() string { return t.Time().Format(time.RFC3339) }

// MarshalJSON implements json.Marshaler.
func (t UnixMillis) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatInt(int64(t), 10)), nil
}

// UnmarshalJSON implements json.Unmarshaler. It accepts both numbers and
// numeric strings for robustness.
func (t *UnixMillis) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		b = b[1 : len(b)-1]
	}
	f, err := strconv.ParseFloat(string(b), 64)
	if err != nil {
		return fmt.Errorf("coinboss: invalid unix-ms timestamp %q", string(b))
	}
	*t = UnixMillis(int64(f))
	return nil
}

// Decimal is a decimal number returned by the API as a JSON string
// (string(decimal) fields in the field tables). It preserves the exact
// textual representation; convert it explicitly with Float or Rat.
//
// UnmarshalJSON also accepts bare JSON numbers for robustness.
type Decimal string

// String returns the exact decimal text.
func (d Decimal) String() string { return string(d) }

// Float parses the decimal to a float64 (may lose precision beyond 15-17
// significant digits; use Rat for exact arithmetic).
func (d Decimal) Float() (float64, error) {
	return strconv.ParseFloat(string(d), 64)
}

// Rat parses the decimal to an exact *big.Rat.
func (d Decimal) Rat() (*big.Rat, error) {
	r, ok := new(big.Rat).SetString(string(d))
	if !ok {
		return nil, fmt.Errorf("coinboss: invalid decimal %q", string(d))
	}
	return r, nil
}

// IsZero reports whether the decimal is empty or numerically zero.
func (d Decimal) IsZero() bool {
	if d == "" {
		return true
	}
	f, err := d.Float()
	return err == nil && f == 0
}

// MarshalJSON implements json.Marshaler, emitting the decimal as a JSON
// string.
func (d Decimal) MarshalJSON() ([]byte, error) { return json.Marshal(string(d)) }

// UnmarshalJSON implements json.Unmarshaler; accepts "123.45" and 123.45.
func (d *Decimal) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		*d = Decimal(b[1 : len(b)-1])
		return nil
	}
	*d = Decimal(b)
	return nil
}
