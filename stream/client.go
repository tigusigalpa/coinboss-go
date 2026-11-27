package stream

import (
	"context"
	"time"
)

// DefaultURL is the CoinBoss WebSocket endpoint.
const DefaultURL = "wss://www.coinboss.com/ws"

// DefaultHandshakeTimeout is the default timeout for the TCP/TLS connect
// and the WebSocket opening handshake.
const DefaultHandshakeTimeout = 10 * time.Second

// DefaultReadTimeout is the default maximum silence tolerated on the
// connection before it is treated as dead. Price ticks arrive
// continuously, so a long silence means the connection is stale.
const DefaultReadTimeout = 90 * time.Second

// Client configures connections to the CoinBoss WebSocket stream. It is
// safe for concurrent use, but each Connect returns an independent Conn.
type Client struct {
	url              string
	handshakeTimeout time.Duration
	readTimeout      time.Duration
}

// Option configures a stream Client.
type Option func(*Client)

// WithURL overrides the WebSocket URL — useful for tests.
func WithURL(u string) Option {
	return func(c *Client) {
		if u != "" {
			c.url = u
		}
	}
}

// WithHandshakeTimeout sets the dial + handshake timeout.
func WithHandshakeTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.handshakeTimeout = d
		}
	}
}

// WithReadTimeout sets the maximum tolerated silence on the connection.
// Zero disables the read deadline.
func WithReadTimeout(d time.Duration) Option {
	return func(c *Client) { c.readTimeout = d }
}

// New creates a stream Client. Defaults: DefaultURL,
// DefaultHandshakeTimeout, DefaultReadTimeout.
func New(opts ...Option) *Client {
	c := &Client{
		url:              DefaultURL,
		handshakeTimeout: DefaultHandshakeTimeout,
		readTimeout:      DefaultReadTimeout,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// URL returns the configured WebSocket URL.
func (c *Client) URL() string { return c.url }

// Conn is one established WebSocket connection. Use a single goroutine
// for Next. Close may run concurrently to interrupt the reader.
type Conn struct {
	nc          *conn
	readTimeout time.Duration
}

// Connect establishes one WebSocket connection and performs the opening
// handshake using ctx. The returned Conn delivers events via Next and
// stays open until closed or disconnected.
func (c *Client) Connect(ctx context.Context) (*Conn, error) {
	nc, err := dialConn(ctx, c.url, c.handshakeTimeout)
	if err != nil {
		return nil, err
	}
	return &Conn{nc: nc, readTimeout: c.readTimeout}, nil
}

// Next blocks until the next stream event arrives, the read deadline
// fires, or the connection breaks. Events of unknown frame types are
// skipped. Returns io.EOF on an orderly server close.
func (cn *Conn) Next() (*Event, error) {
	if cn.readTimeout > 0 {
		cn.nc.setReadDeadline(time.Now().Add(cn.readTimeout))
	}
	for {
		raw, err := cn.nc.readMessage()
		if err != nil {
			return nil, err
		}
		ev, err := parseEvent(raw)
		if err != nil {
			return nil, err
		}
		if ev == nil {
			continue // unknown frame type
		}
		return ev, nil
	}
}

// Ping sends a protocol-level ping.
func (cn *Conn) Ping() error { return cn.nc.ping() }

// Close sends a close frame and releases the connection.
func (cn *Conn) Close() error { return cn.nc.close() }
