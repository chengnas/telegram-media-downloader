package app

import (
	"context"
	"errors"
	"sync"
	"time"
)

// genCache shares concurrent loads and prevents invalidated loads from
// replacing or returning a newer generation's value.
type genCache struct {
	mu     sync.Mutex
	ttl    time.Duration
	valid  bool
	at     time.Time
	value  int64
	err    error
	epoch  uint64
	flight *cacheFlight
}

type cacheFlight struct {
	done  chan struct{}
	value int64
	err   error
}

func newGenCache(ttl time.Duration) genCache { return genCache{ttl: ttl} }

func (c *genCache) get(load func() (int64, error)) (int64, error) {
	return c.getContext(context.Background(), load)
}

func (c *genCache) getContext(ctx context.Context, load func() (int64, error)) (int64, error) {
	return c.getContextWithErrorTTL(ctx, load, 0)
}

func (c *genCache) getContextWithErrorTTL(ctx context.Context, load func() (int64, error), errorTTL time.Duration) (int64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		c.mu.Lock()
		ttl := c.ttl
		if c.err != nil {
			ttl = errorTTL
		}
		if c.valid && time.Since(c.at) < ttl {
			v, err := c.value, c.err
			c.mu.Unlock()
			return v, err
		}
		if f := c.flight; f != nil {
			epoch := c.epoch
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-f.done:
			}
			c.mu.Lock()
			current := epoch == c.epoch
			c.mu.Unlock()
			if current {
				if (errors.Is(f.err, context.Canceled) || errors.Is(f.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return f.value, f.err
			}
			continue
		}
		f := &cacheFlight{done: make(chan struct{})}
		c.flight = f
		epoch := c.epoch
		started := time.Now()
		c.mu.Unlock()

		v, err := load()
		c.mu.Lock()
		f.value, f.err = v, err
		current := epoch == c.epoch
		if current && (err == nil || (errorTTL > 0 && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded))) {
			c.value, c.err, c.at, c.valid = v, err, started, true
			if err != nil {
				c.at = time.Now()
			}
		}
		if c.flight == f {
			c.flight = nil
		}
		close(f.done)
		c.mu.Unlock()
		if current {
			return v, err
		}
	}
}

func (c *genCache) invalidate() {
	c.mu.Lock()
	c.valid = false
	c.epoch++
	c.flight = nil
	c.mu.Unlock()
}
