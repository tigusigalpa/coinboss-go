package coinboss

import (
	"sync"
	"time"
)

// responseCache is a small in-memory TTL cache for raw response bodies,
// keyed by the full request URL. Disabled by default (see WithCache).
type responseCache struct {
	mu    sync.Mutex
	ttl   time.Duration
	items map[string]cacheItem
	done  chan struct{}
}

type cacheItem struct {
	body      []byte
	expiresAt time.Time
}

func newResponseCache(ttl time.Duration) *responseCache {
	c := &responseCache{
		ttl:   ttl,
		items: make(map[string]cacheItem),
		done:  make(chan struct{}),
	}
	go c.janitor()
	return c
}

func (c *responseCache) get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[key]
	if !ok || time.Now().After(it.expiresAt) {
		return nil, false
	}
	return it.body, true
}

func (c *responseCache) set(key string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[key] = cacheItem{body: body, expiresAt: time.Now().Add(c.ttl)}
}

func (c *responseCache) close() {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
}

func (c *responseCache) janitor() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-t.C:
			c.mu.Lock()
			now := time.Now()
			for k, it := range c.items {
				if now.After(it.expiresAt) {
					delete(c.items, k)
				}
			}
			c.mu.Unlock()
		}
	}
}
