package app

import (
	"sync"
	"time"
)

// genCache is a small TTL cache whose loads are guarded by an epoch, so a
// load that started before an invalidation — or before a newer load — can
// never write its value back over a fresher one.
//
// The failure it prevents: catalogBytes has a 10 s TTL. A query that
// starts just before the TTL expires (or before a mutation invalidates
// the cache) can finish after a fresh value was already cached and
// overwrite it with its older snapshot. The disk rotator reads the same
// cache, so a stale write-back could make a sweep act on a pre-deletion
// total.
type genCache struct {
	mu    sync.Mutex
	ttl   time.Duration
	valid bool
	at    time.Time
	value int64
	epoch uint64
}

func newGenCache(ttl time.Duration) genCache { return genCache{ttl: ttl} }

// get returns the cached value when fresh, otherwise runs load and caches
// its result — but only if no invalidation and no newer load started while
// it was running. The loaded value is still returned to the caller even
// when it is too stale to cache: it was fresh when the query ran.
func (c *genCache) get(load func() (int64, error)) (int64, error) {
	c.mu.Lock()
	if c.valid && time.Since(c.at) < c.ttl {
		v := c.value
		c.mu.Unlock()
		return v, nil
	}
	// Claim the next epoch: any load or invalidation after this point
	// makes this load's result unwritable.
	epoch := c.epoch + 1
	c.epoch = epoch
	c.mu.Unlock()

	v, err := load()
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	if epoch == c.epoch {
		c.value, c.at, c.valid = v, time.Now(), true
	}
	c.mu.Unlock()
	return v, nil
}

// invalidate drops the cached value and retires every load in flight:
// their results may still be returned to their callers, but they can no
// longer be written back.
func (c *genCache) invalidate() {
	c.mu.Lock()
	c.valid = false
	c.epoch++
	c.mu.Unlock()
}
