package cache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

func TestCacheCleanRegistryLifecycle(t *testing.T) {
	cleanState.reset()
	t.Cleanup(cleanState.reset)

	assert.True(t, cleanState.acquire("k1"))
	assert.False(t, cleanState.acquire("k1"), "same key must have only one pending chain")
	assert.True(t, cleanState.isPending("k1"))

	cleanState.markDirty("k1")
	assert.False(t, cleanState.isPending("k1"))
	assert.True(t, cleanState.containsDirty("k1"))
	assert.Contains(t, DirtyCacheKeys(), "k1")

	// A later invalidation failure for the same key starts a fresh chain.
	assert.True(t, cleanState.acquire("k1"))
	// A successful deletion writes the key off, including the dirty record.
	cleanState.writeOff("k1")
	assert.False(t, cleanState.isPending("k1"))
	assert.False(t, cleanState.containsDirty("k1"))

	cleanState.markDirty("a", "b")
	assert.ElementsMatch(t, []string{"a", "b"}, DirtyCacheKeys())
	cleanState.writeOff("a")
	assert.ElementsMatch(t, []string{"b"}, DirtyCacheKeys())
}

// TestCacheAddCleanTaskCoalescesSameKey drives the real timing wheel: two
// registrations for the same cache key (as if from two CachedConn instances)
// must result in a single chain whose first task runs and writes the key off;
// the second task is never scheduled.
func TestCacheAddCleanTaskCoalescesSameKey(t *testing.T) {
	cleanState.reset()
	t.Cleanup(cleanState.reset)

	const key = "coalesce-e2e-key"
	firstRan := make(chan struct{}, 1)
	var secondCalls atomic.Int32

	AddCleanTask(key, func() error {
		firstRan <- struct{}{}
		return nil
	})
	AddCleanTask(key, func() error {
		secondCalls.Add(1)
		return nil
	})
	// Empty keys are ignored instead of panicking.
	AddCleanTask("", func() error { return nil })

	select {
	case <-firstRan:
	case <-time.After(3 * time.Second):
		t.Fatal("the coalesced clean task was not executed")
	}

	assert.Eventually(t, func() bool {
		return !cleanState.isPending(key)
	}, 2*time.Second, 20*time.Millisecond)
	assert.False(t, cleanState.containsDirty(key))

	// Give a wrongly-scheduled duplicate chain a chance to run.
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, int32(0), secondCalls.Load())
}

func TestCacheCleanSuccessWritesOff(t *testing.T) {
	cleanState.reset()
	t.Cleanup(cleanState.reset)

	const key = "write-off-key"
	assert.True(t, cleanState.acquire(key))

	done := make(chan struct{}, 1)
	dt := delayTask{
		delay: time.Second,
		task: func() error {
			done <- struct{}{}
			return nil
		},
		keys: []string{key},
	}

	clean(key, dt)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("clean task was not executed")
	}

	assert.Eventually(t, func() bool {
		return !cleanState.isPending(key)
	}, time.Second, 10*time.Millisecond)
	assert.False(t, cleanState.containsDirty(key))
	assert.NotContains(t, DirtyCacheKeys(), key)
}

func TestCacheCleanExhaustionMarksDirty(t *testing.T) {
	cleanState.reset()
	t.Cleanup(cleanState.reset)

	const key = "dirty-enum-key"
	assert.True(t, cleanState.acquire(key))

	// time.Hour is the last backoff step; no further retry is scheduled,
	// so the chain gives up and must publish the key to the dirty set.
	dt := delayTask{
		delay: time.Hour,
		task:  func() error { return errors.New("mock delete failed") },
		keys:  []string{key},
	}

	clean(key, dt)

	assert.Eventually(t, func() bool {
		return cleanState.containsDirty(key)
	}, 2*time.Second, 20*time.Millisecond)
	assert.False(t, cleanState.isPending(key))
	assert.Contains(t, DirtyCacheKeys(), key)
}

// TestCacheCleanRetryFailureKeepsPending verifies that a retryable failure
// keeps the key in the pending bookkeeping (the chain re-arms with backoff)
// and does not publish it to the dirty set before exhaustion.
func TestCacheCleanRetryFailureKeepsPending(t *testing.T) {
	cleanState.reset()
	t.Cleanup(cleanState.reset)

	const key = "retry-pending-key"
	assert.True(t, cleanState.acquire(key))

	dt := delayTask{
		delay: time.Second,
		task:  func() error { return errors.New("mock delete failed") },
		keys:  []string{key},
	}

	clean(key, dt)

	assert.Eventually(t, func() bool {
		// The worker processed the failure and re-armed the chain.
		return !cleanState.containsDirty(key) && cleanState.isPending(key)
	}, time.Second, 10*time.Millisecond)
	assert.Empty(t, DirtyCacheKeys())
}

func TestCacheDelCtxSuccessClearsDirty(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	const key = "recovered-dirty-key"
	mr.Set(key, `"stale"`)

	cleanState.reset()
	t.Cleanup(cleanState.reset)
	cleanState.markDirty(key)
	assert.Contains(t, DirtyCacheKeys(), key)

	cn := cacheNode{rds: redis.New(mr.Addr())}
	assert.NoError(t, cn.DelCtx(context.Background(), key))
	assert.Empty(t, DirtyCacheKeys())

	_, err = mr.Get(key)
	assert.Equal(t, miniredis.ErrKeyNotFound, err)
}
