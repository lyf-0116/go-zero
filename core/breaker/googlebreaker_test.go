package breaker

import (
	"errors"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/zeromicro/go-zero/core/collection"
	"github.com/zeromicro/go-zero/core/mathx"
	"github.com/zeromicro/go-zero/core/stat"
	"github.com/zeromicro/go-zero/core/syncx"
)

const (
	testBuckets  = 10
	testInterval = time.Millisecond * 10
)

func init() {
	stat.SetReporter(nil)
}

func getGoogleBreaker() *googleBreaker {
	st := collection.NewRollingWindow[int64, *bucket](func() *bucket {
		return new(bucket)
	}, testBuckets, testInterval)
	return &googleBreaker{
		stat:     st,
		k:        5,
		proba:    mathx.NewProba(),
		lastPass: syncx.NewAtomicDuration(),
	}
}

func newProductionGoogleBreaker() *googleBreaker {
	b := getGoogleBreaker()
	b.k = k
	return b
}

func markSuccessWithDuration(b *googleBreaker, count int, sleep time.Duration) {
	for i := 0; i < count; i++ {
		b.markSuccess()
		time.Sleep(sleep)
	}
}

func markFailedWithDuration(b *googleBreaker, count int, sleep time.Duration) {
	for i := 0; i < count; i++ {
		b.markFailure()
		time.Sleep(sleep)
	}
}

func TestGoogleBreakerClose(t *testing.T) {
	b := getGoogleBreaker()
	markSuccess(b, 80)
	assert.Nil(t, b.accept())
	markSuccess(b, 120)
	assert.Nil(t, b.accept())
}

func TestGoogleBreakerOpen(t *testing.T) {
	b := getGoogleBreaker()
	markSuccess(b, 10)
	assert.Nil(t, b.accept())
	markFailed(b, 100000)
	time.Sleep(testInterval * 2)
	verify(t, func() bool {
		return b.accept() != nil
	})
}

func TestGoogleBreakerRecover(t *testing.T) {
	st := collection.NewRollingWindow[int64, *bucket](func() *bucket {
		return new(bucket)
	}, testBuckets*2, testInterval)
	b := &googleBreaker{
		stat:     st,
		k:        k,
		proba:    mathx.NewProba(),
		lastPass: syncx.NewAtomicDuration(),
	}
	for i := 0; i < testBuckets; i++ {
		for j := 0; j < 100; j++ {
			b.stat.Add(1)
		}
		time.Sleep(testInterval)
	}
	for i := 0; i < testBuckets; i++ {
		for j := 0; j < 100; j++ {
			b.stat.Add(0)
		}
		time.Sleep(testInterval)
	}
	verify(t, func() bool {
		return b.accept() == nil
	})
}

func TestGoogleBreakerFallback(t *testing.T) {
	b := getGoogleBreaker()
	markSuccess(b, 1)
	assert.Nil(t, b.accept())
	markFailed(b, 10000)
	time.Sleep(testInterval * 2)
	verify(t, func() bool {
		return b.doReq(func() error {
			return errors.New("any")
		}, func(err error) error {
			return nil
		}, defaultAcceptable) == nil
	})
}

func TestGoogleBreakerReject(t *testing.T) {
	b := getGoogleBreaker()
	markSuccess(b, 100)
	assert.Nil(t, b.accept())
	markFailed(b, 10000)
	time.Sleep(testInterval)
	assert.Equal(t, ErrServiceUnavailable, b.doReq(func() error {
		return ErrServiceUnavailable
	}, nil, defaultAcceptable))
}

func TestGoogleBreakerMoreFallingBuckets(t *testing.T) {
	t.Parallel()

	t.Run("more falling buckets", func(t *testing.T) {
		b := getGoogleBreaker()

		func() {
			stopChan := time.After(testInterval * 6)
			for {
				time.Sleep(time.Millisecond)
				select {
				case <-stopChan:
					return
				default:
					assert.Error(t, b.doReq(func() error {
						return errors.New("foo")
					}, func(err error) error {
						return err
					}, func(err error) bool {
						return err == nil
					}))
				}
			}
		}()

		var count int
		for i := 0; i < 100; i++ {
			if errors.Is(b.doReq(func() error {
				return ErrServiceUnavailable
			}, nil, defaultAcceptable), ErrServiceUnavailable) {
				count++
			}
		}
		assert.True(t, count > 90)
	})
}

func TestGoogleBreakerAcceptable(t *testing.T) {
	b := getGoogleBreaker()
	errAcceptable := errors.New("any")
	assert.Equal(t, errAcceptable, b.doReq(func() error {
		return errAcceptable
	}, nil, func(err error) bool {
		return errors.Is(err, errAcceptable)
	}))
}

func TestGoogleBreakerNotAcceptable(t *testing.T) {
	b := getGoogleBreaker()
	errAcceptable := errors.New("any")
	assert.Equal(t, errAcceptable, b.doReq(func() error {
		return errAcceptable
	}, nil, func(err error) bool {
		return !errors.Is(err, errAcceptable)
	}))
}

func TestGoogleBreakerPanic(t *testing.T) {
	b := getGoogleBreaker()
	assert.Panics(t, func() {
		_ = b.doReq(func() error {
			panic("fail")
		}, nil, defaultAcceptable)
	})
}

func TestGoogleBreakerHalfOpen(t *testing.T) {
	b := getGoogleBreaker()
	assert.Nil(t, b.accept())
	t.Run("accept single failed/accept", func(t *testing.T) {
		markFailed(b, 10000)
		time.Sleep(testInterval * 2)
		verify(t, func() bool {
			return b.accept() != nil
		})
	})
	t.Run("accept single failed/allow", func(t *testing.T) {
		markFailed(b, 10000)
		time.Sleep(testInterval * 2)
		verify(t, func() bool {
			_, err := b.allow()
			return err != nil
		})
	})
	time.Sleep(testInterval * testBuckets)
	t.Run("accept single succeed", func(t *testing.T) {
		assert.Nil(t, b.accept())
		markSuccess(b, 10000)
		verify(t, func() bool {
			return b.accept() == nil
		})
	})
}

func TestGoogleBreakerSelfProtection(t *testing.T) {
	t.Run("total request < 100", func(t *testing.T) {
		b := getGoogleBreaker()
		markFailed(b, 4)
		time.Sleep(testInterval)
		assert.Nil(t, b.accept())
	})
	t.Run("total request > 100, total < 2 * success", func(t *testing.T) {
		b := getGoogleBreaker()
		size := rand.Intn(10000)
		accepts := size + 1
		markSuccess(b, accepts)
		markFailed(b, size-accepts)
		assert.Nil(t, b.accept())
	})
}

func TestGoogleBreakerHistory(t *testing.T) {
	sleep := testInterval
	t.Run("accepts == total", func(t *testing.T) {
		b := getGoogleBreaker()
		markSuccessWithDuration(b, 10, sleep/2)
		result := b.history()
		assert.Equal(t, int64(10), result.accepts)
		assert.Equal(t, int64(10), result.total)
	})

	t.Run("fail == total", func(t *testing.T) {
		b := getGoogleBreaker()
		markFailedWithDuration(b, 10, sleep/2)
		result := b.history()
		assert.Equal(t, int64(0), result.accepts)
		assert.Equal(t, int64(10), result.total)
	})

	t.Run("accepts = 1/2 * total, fail = 1/2 * total", func(t *testing.T) {
		b := getGoogleBreaker()
		markFailedWithDuration(b, 5, sleep/2)
		markSuccessWithDuration(b, 5, sleep/2)
		result := b.history()
		assert.Equal(t, int64(5), result.accepts)
		assert.Equal(t, int64(10), result.total)
	})

	t.Run("auto reset rolling counter", func(t *testing.T) {
		b := getGoogleBreaker()
		time.Sleep(testInterval * testBuckets)
		result := b.history()
		assert.Equal(t, int64(0), result.accepts)
		assert.Equal(t, int64(0), result.total)
	})

	t.Run("mixed buckets are counted as failing buckets", func(t *testing.T) {
		b := getGoogleBreaker()
		// success and failure land in the same bucket, which used to reset
		// the failing bucket counter and made such windows invisible.
		b.markFailure()
		b.markSuccess()
		result := b.history()
		assert.Equal(t, int64(1), result.failingBuckets)
		assert.Equal(t, int64(0), result.workingBuckets)
		assert.Equal(t, int64(1), result.accepts)
		assert.Equal(t, int64(2), result.total)
	})
}

func TestGoogleBreakerDropRatioTracksFailureRate(t *testing.T) {
	// The rejection ratio has to rise together with the failure rate instead
	// of staying near zero when successes and failures share the window.
	build := func(failures, successes int) *googleBreaker {
		b := newProductionGoogleBreaker()
		for i := 0; i < failures; i++ {
			b.markFailure()
		}
		for i := 0; i < successes; i++ {
			b.markSuccess()
		}
		return b
	}

	dropRatio := func(b *googleBreaker, total int) float64 {
		var dropped int
		for i := 0; i < total; i++ {
			if err := b.accept(); err != nil {
				dropped++
			}
		}
		return float64(dropped) / float64(total)
	}

	// 10% failures, plenty of traffic: self protection keeps the breaker closed.
	light := build(100, 900)
	assert.Less(t, dropRatio(light, 2000), 0.1)

	// 50% failures: the breaker starts shedding a meaningful share of traffic.
	medium := build(500, 500)
	mediumRatio := dropRatio(medium, 2000)
	assert.Greater(t, mediumRatio, 0.2)

	// 90% failures with sporadic successes: the breaker must shed most traffic.
	heavy := build(900, 100)
	heavyRatio := dropRatio(heavy, 2000)
	assert.Greater(t, heavyRatio, 0.75)
	assert.Greater(t, heavyRatio, mediumRatio)
}

func TestGoogleBreakerMixedBucketsAcrossWindow(t *testing.T) {
	// Every bucket mixes failures and successes: before the fix the streak
	// counters reset to zero on each mixed bucket and the breaker stayed
	// lenient; now every failing bucket is counted across the whole window.
	b := newProductionGoogleBreaker()
	for i := 0; i < testBuckets; i++ {
		for j := 0; j < 90; j++ {
			b.markFailure()
		}
		for j := 0; j < 10; j++ {
			b.markSuccess()
		}
		time.Sleep(testInterval)
	}

	result := b.history()
	assert.Greater(t, result.failingBuckets, int64(testBuckets/2))
	assert.Equal(t, int64(0), result.workingBuckets)

	var dropped int
	const trials = 2000
	for i := 0; i < trials; i++ {
		if err := b.accept(); err != nil {
			dropped++
		}
	}
	assert.Greater(t, float64(dropped)/trials, 0.7)
}

func TestGoogleBreakerLowVolumeFailure(t *testing.T) {
	b := getGoogleBreaker()
	// one or two failures on a low-traffic service must not open the breaker.
	b.markSuccess()
	b.markFailure()
	b.markFailure()
	for i := 0; i < 100; i++ {
		assert.Nil(t, b.accept())
	}
}

func TestGoogleBreakerShortFailureBurst(t *testing.T) {
	b := newProductionGoogleBreaker()
	// healthy history first
	for i := 0; i < testBuckets; i++ {
		for j := 0; j < 100; j++ {
			b.markSuccess()
		}
		time.Sleep(testInterval)
	}
	// a few tens of milliseconds of consecutive failures
	for i := 0; i < 2; i++ {
		for j := 0; j < 100; j++ {
			b.markFailure()
		}
		time.Sleep(testInterval)
	}

	var dropped int
	const trials = 2000
	for i := 0; i < trials; i++ {
		if err := b.accept(); err != nil {
			dropped++
		}
	}
	// most requests still pass because the healthy history dominates the window.
	assert.Less(t, float64(dropped)/trials, 0.2)
}

func TestGoogleBreakerRecoveryTime(t *testing.T) {
	b := getGoogleBreaker()
	markSuccess(b, 100)
	markFailed(b, 100000)
	time.Sleep(testInterval * 2)
	verify(t, func() bool {
		return b.accept() != nil
	})

	// The outage is over: requests that get through now succeed, like real
	// traffic. Probe successes age the failure history out of the window.
	start := time.Now()
	deadline := start.Add(time.Second * 2)
	recovered := false
	for time.Now().Before(deadline) {
		if err := b.accept(); err != nil {
			time.Sleep(time.Millisecond)
			continue
		}

		b.markSuccess()
		var allowed int
		for i := 0; i < 20; i++ {
			if err := b.accept(); err == nil {
				allowed++
				b.markSuccess()
			}
		}
		if allowed == 20 {
			recovered = true
			break
		}
	}

	if !recovered {
		t.Fatal("breaker did not recover within 2s")
	}

	// recovery happens within one window plus the probing interval, and once
	// recovered the breaker lets the whole traffic through in a single step.
	assert.Less(t, time.Since(start), testInterval*time.Duration(testBuckets)+forcePassDuration)
	var droppedAfterRecovery int
	for i := 0; i < 1000; i++ {
		if err := b.accept(); err != nil {
			droppedAfterRecovery++
		}
		b.markSuccess()
	}
	assert.Zero(t, droppedAfterRecovery)
}

func BenchmarkGoogleBreakerAllow(b *testing.B) {
	breaker := getGoogleBreaker()
	b.ResetTimer()
	for i := 0; i <= b.N; i++ {
		_ = breaker.accept()
		if i%2 == 0 {
			breaker.markSuccess()
		} else {
			breaker.markFailure()
		}
	}
}

func BenchmarkGoogleBreakerDoReq(b *testing.B) {
	breaker := getGoogleBreaker()
	b.ResetTimer()
	for i := 0; i <= b.N; i++ {
		_ = breaker.doReq(func() error {
			return nil
		}, nil, defaultAcceptable)
	}
}

func markSuccess(b *googleBreaker, count int) {
	for i := 0; i < count; i++ {
		p, err := b.allow()
		if err != nil {
			break
		}
		p.Accept()
	}
}

func markFailed(b *googleBreaker, count int) {
	for i := 0; i < count; i++ {
		p, err := b.allow()
		if err == nil {
			p.Reject()
		}
	}
}
