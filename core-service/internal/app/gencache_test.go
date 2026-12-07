package app

import (
	"sync"
	"testing"
	"time"
)

// TestGenCacheStaleLoadCannotOverwriteFreshValue reproduces the
// catalogBytes race: a load that starts before an invalidation finishes
// after a fresh value was cached, and must not write its older snapshot
// back over it. The interleaving is driven by channels, not timing, so
// it fails deterministically on the old unguarded cache.
func TestGenCacheStaleLoadCannotOverwriteFreshValue(t *testing.T) {
	c := newGenCache(time.Minute)
	// Seed the cache with 4.
	if v, err := c.get(func() (int64, error) { return 4, nil }); err != nil || v != 4 {
		t.Fatalf("seed = %d, %v", v, err)
	}
	// A load that blocks until released, returning the pre-mutation total.
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	staleLoad := func() (int64, error) {
		once.Do(func() { close(started) })
		<-release
		return 8, nil
	}
	// The seed expires and the stale load starts.
	c.invalidate()
	done := make(chan int64, 1)
	go func() {
		v, err := c.get(staleLoad)
		if err != nil {
			t.Error(err)
			return
		}
		done <- v
	}()
	<-started
	// While the stale load is in flight a mutation lands: invalidate,
	// then a fresh load caches the new total.
	c.invalidate()
	if v, err := c.get(func() (int64, error) { return 12, nil }); err != nil || v != 12 {
		t.Fatalf("fresh = %d, %v", v, err)
	}
	close(release)
	if v := <-done; v != 8 {
		t.Fatalf("stale load returned %d, want 8", v)
	}
	// The stale result was returned to its caller, but the cache must
	// still hold the fresh value.
	if v, err := c.get(func() (int64, error) { t.Fatal("fresh value must be served from cache"); return 0, nil }); err != nil || v != 12 {
		t.Fatalf("cached = %d, %v (want 12)", v, err)
	}
}

// TestGenCacheNewerLoadWins covers the same hazard without any
// invalidation: two loads miss at once, the earlier-started one finishes
// last, and its older result must not overwrite the newer load's value.
func TestGenCacheNewerLoadWins(t *testing.T) {
	c := newGenCache(time.Minute)
	slowRelease := make(chan struct{})
	slowStarted := make(chan struct{})
	var once sync.Once
	slowLoad := func() (int64, error) {
		once.Do(func() { close(slowStarted) })
		<-slowRelease
		return 8, nil
	}
	slowDone := make(chan int64, 1)
	go func() {
		v, err := c.get(slowLoad)
		if err != nil {
			t.Error(err)
			return
		}
		slowDone <- v
	}()
	<-slowStarted
	// A second load starts and finishes while the first is still running.
	if v, err := c.get(func() (int64, error) { return 12, nil }); err != nil || v != 12 {
		t.Fatalf("newer load = %d, %v", v, err)
	}
	close(slowRelease)
	if v := <-slowDone; v != 8 {
		t.Fatalf("slow load returned %d, want 8", v)
	}
	if v, err := c.get(func() (int64, error) { t.Fatal("newer value must be served from cache"); return 0, nil }); err != nil || v != 12 {
		t.Fatalf("cached = %d, %v (want 12)", v, err)
	}
}
