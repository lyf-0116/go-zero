package cache

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/collection"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/stat"
	"github.com/zeromicro/go-zero/core/threading"
)

const (
	timingWheelSlots = 300
	cleanWorkers     = 5
)

var (
	// use atomic to avoid data race in unit tests
	timingWheel atomic.Value
	taskRunner  = threading.NewTaskRunner(cleanWorkers)

	// cleanState is the process-wide bookkeeping of cache keys with pending
	// deletion chains and of keys whose retries have been exhausted. It is
	// shared by every cache node and CachedConn in the process, so failures
	// for the same cache key coalesce into a single retry chain instead of
	// building several unrelated chains.
	cleanState = newCleanRegistry()
)

type delayTask struct {
	delay time.Duration
	task  func() error
	keys  []string
}

// cleanRegistry tracks the asynchronous cache deletion chains keyed by cache
// key. pending holds keys with an active retry chain, dirty holds keys that
// exhausted all retries and may still serve stale values.
type cleanRegistry struct {
	mu      sync.Mutex
	pending map[string]struct{}
	dirty   *collection.Set[string]
}

func newCleanRegistry() *cleanRegistry {
	return &cleanRegistry{
		pending: make(map[string]struct{}),
		dirty:   collection.NewSet[string](),
	}
}

// acquire marks key as having a pending compensation chain. It returns false
// when a chain for key is already active, in which case the caller must not
// schedule another one because the existing chain deletes the same key.
func (r *cleanRegistry) acquire(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.pending[key]; ok {
		return false
	}

	r.pending[key] = struct{}{}
	return true
}

// release removes the pending marker without changing the dirty set.
func (r *cleanRegistry) release(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.pending, key)
}

// writeOff records a successful deletion: the chain is finished and the key
// is removed from the dirty set as well.
func (r *cleanRegistry) writeOff(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, key := range keys {
		delete(r.pending, key)
		r.dirty.Remove(key)
	}
}

// markDirty records keys whose compensation chains exhausted all backoffs.
func (r *cleanRegistry) markDirty(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, key := range keys {
		delete(r.pending, key)
		r.dirty.Add(key)
	}
}

// clearDirty removes keys from the dirty set after a synchronous deletion was
// confirmed. It leaves pending chains untouched: an active chain still owns
// its own bookkeeping and will write the key off when it succeeds.
func (r *cleanRegistry) clearDirty(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, key := range keys {
		r.dirty.Remove(key)
	}
}

// DirtyKeys returns a snapshot of keys that are still known to be dirty
// because their deletion retries were exhausted.
func (r *cleanRegistry) DirtyKeys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.dirty.Keys()
}

func (r *cleanRegistry) isPending(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	_, ok := r.pending[key]
	return ok
}

func (r *cleanRegistry) containsDirty(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.dirty.Contains(key)
}

// reset clears all bookkeeping. It is intended for unit tests that swap the
// global timing wheel.
func (r *cleanRegistry) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.pending = make(map[string]struct{})
	r.dirty.Clear()
}

func init() {
	tw, err := collection.NewTimingWheel(time.Second, timingWheelSlots, clean)
	logx.Must(err)
	timingWheel.Store(tw)

	proc.AddShutdownListener(func() {
		if err := tw.Drain(clean); err != nil {
			logx.Errorf("failed to drain timing wheel: %v", err)
		}
	})
}

// AddCleanTask adds an asynchronous cache deletion task for the given cache
// key. The timing wheel entry is keyed by the cache key itself, and only one
// pending chain is kept per key: repeated deletion failures for the same key
// from different cache nodes or connections coalesce into the existing chain.
// When the deletion eventually succeeds, the key is written off; when all
// retries are exhausted, the key is recorded in the enumerable dirty set
// returned by DirtyCacheKeys.
func AddCleanTask(key string, task func() error) {
	if len(key) == 0 {
		logx.Errorf("failed to add clean task: empty cache key")
		return
	}

	// Another chain for the same key is already pending, possibly registered
	// by a different CachedConn. Reuse it instead of building a second chain.
	if !cleanState.acquire(key) {
		return
	}

	tw := timingWheel.Load().(*collection.TimingWheel)
	dt := delayTask{
		delay: time.Second,
		task:  task,
		keys:  []string{key},
	}

	if err := tw.SetTimer(key, dt, time.Second); err != nil {
		cleanState.release(key)
		logx.Errorf("failed to set timer for cache key: %q, error: %v", key, err)
	}
}

// DirtyCacheKeys returns a snapshot of the cache keys whose asynchronous
// deletion retries have been exhausted and which may therefore still hold
// stale values. The result can be used by monitoring, alerting or manual
// invalidation tooling to answer "which keys are still dirty".
func DirtyCacheKeys() []string {
	return cleanState.DirtyKeys()
}

func clean(key, value any) {
	taskRunner.Schedule(func() {
		dt := value.(delayTask)
		err := dt.task()
		if err == nil {
			// The cache key was deleted, write the compensation entry off.
			cleanState.writeOff(dt.keys...)
			return
		}

		next, ok := nextDelay(dt.delay)
		if ok {
			dt.delay = next
			tw := timingWheel.Load().(*collection.TimingWheel)
			if err = tw.SetTimer(key, dt, next); err != nil {
				// No further retry can be scheduled, so keep the key in the
				// enumerable dirty set instead of losing it.
				cleanState.markDirty(dt.keys...)
				logx.Errorf("failed to set timer for cache key: %s, error: %v", key, err)
			}
		} else {
			// Backoff exhausted: record the key so it stays enumerable.
			cleanState.markDirty(dt.keys...)
			msg := fmt.Sprintf("retried but failed to clear cache with keys: %q, error: %v",
				formatKeys(dt.keys), err)
			logx.Error(msg)
			stat.Report(msg)
		}
	})
}

func nextDelay(delay time.Duration) (time.Duration, bool) {
	switch delay {
	case time.Second:
		return time.Second * 5, true
	case time.Second * 5:
		return time.Minute, true
	case time.Minute:
		return time.Minute * 5, true
	case time.Minute * 5:
		return time.Hour, true
	default:
		return 0, false
	}
}
