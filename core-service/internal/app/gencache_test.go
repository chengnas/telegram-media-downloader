package app

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGenCacheSharesConcurrentLoads(t *testing.T) {
	c := newGenCache(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	load := func() (int64, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return 42, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := c.get(load)
			if err != nil || v != 42 {
				t.Errorf("got %d, %v", v, err)
			}
		}()
	}
	<-started
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("loads = %d", calls.Load())
	}
}

func TestGenCacheInvalidatedLoadCannotReturnOrOverwriteOldValue(t *testing.T) {
	c := newGenCache(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	result := make(chan int64, 1)
	go func() { v, _ := c.get(func() (int64, error) { close(started); <-release; return 1, nil }); result <- v }()
	<-started
	c.invalidate()
	if v, err := c.get(func() (int64, error) { return 2, nil }); err != nil || v != 2 {
		t.Fatalf("fresh = %d, %v", v, err)
	}
	close(release)
	if v := <-result; v != 2 {
		t.Fatalf("old caller returned %d", v)
	}
	if v, _ := c.get(func() (int64, error) { return 3, nil }); v != 2 {
		t.Fatalf("cached = %d", v)
	}
}

type observedContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestGenCacheWaiterCancellationDoesNotCancelLoad(t *testing.T) {
	c := newGenCache(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	result := make(chan int64, 1)
	go func() {
		v, _ := c.getContext(context.Background(), func() (int64, error) {
			close(started)
			<-release
			return 42, nil
		})
		result <- v
	}()
	<-started
	base, cancel := context.WithCancel(context.Background())
	ctx := &observedContext{Context: base, waiting: make(chan struct{})}
	waiter := make(chan error, 1)
	go func() {
		_, err := c.getContext(ctx, func() (int64, error) { return 0, errors.New("unexpected load") })
		waiter <- err
	}()
	<-ctx.waiting
	cancel()
	select {
	case err := <-waiter:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter: %v", err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("waiter did not exit")
	}
	close(release)
	select {
	case v := <-result:
		if v != 42 {
			t.Fatalf("load returned %d", v)
		}
	case <-time.After(time.Second):
		t.Fatal("load did not finish")
	}
}

func TestGenCacheRetriesCanceledSharedLoad(t *testing.T) {
	c := newGenCache(time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	go func() {
		_, _ = c.getContext(context.Background(), func() (int64, error) {
			close(started)
			<-release
			return 0, context.Canceled
		})
	}()
	<-started
	result := make(chan int64, 1)
	ctx := &observedContext{Context: context.Background(), waiting: make(chan struct{})}
	go func() {
		v, err := c.getContext(ctx, func() (int64, error) { return 7, nil })
		if err != nil {
			t.Errorf("retry: %v", err)
		}
		result <- v
	}()
	<-ctx.waiting
	close(release)
	select {
	case v := <-result:
		if v != 7 {
			t.Fatalf("retry = %d", v)
		}
	case <-time.After(time.Second):
		t.Fatal("retry did not finish")
	}
}

func TestGenCacheDoesNotCacheErrors(t *testing.T) {
	c := newGenCache(time.Minute)
	failure := errors.New("scan failed")
	if _, err := c.get(func() (int64, error) { return 0, failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if v, err := c.get(func() (int64, error) { return 7, nil }); err != nil || v != 7 {
		t.Fatalf("retry = %d, %v", v, err)
	}
}

func TestGenCacheShortErrorTTL(t *testing.T) {
	c := newGenCache(time.Minute)
	failure := errors.New("incomplete")
	var calls int
	load := func() (int64, error) { calls++; return 12, failure }
	for i := 0; i < 3; i++ {
		v, err := c.getContextWithErrorTTL(context.Background(), load, time.Second)
		if v != 12 || !errors.Is(err, failure) {
			t.Fatalf("partial result = %d, %v", v, err)
		}
	}
	if calls != 1 {
		t.Fatalf("loads = %d", calls)
	}
	c.mu.Lock()
	c.at = time.Now().Add(-2 * time.Second)
	c.mu.Unlock()
	if v, err := c.getContextWithErrorTTL(context.Background(), func() (int64, error) { return 20, nil }, time.Second); v != 20 || err != nil {
		t.Fatalf("recovery = %d, %v", v, err)
	}
}
