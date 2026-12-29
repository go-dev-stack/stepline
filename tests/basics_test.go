package tests_test

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-dev-stack/stepline"
	"github.com/go-dev-stack/stepline/store/redisstore"
)

const (
	// interval is big enough to avoid problems with late goroutine awakening and
	// small enough to not run tests for too long.
	rate     = 200
	interval = 5 * time.Millisecond

	immediateLimit = interval * 80 / 100

	longDeadline  = 5 * time.Second
	shortDeadline = time.Millisecond
)

func TestWait(t *testing.T) {
	t.Parallel()

	t.Run("returns immediately on first ever ticket", func(t *testing.T) {
		t.Parallel()

		limiter := newLimiter(t)

		ctx, cancel := context.WithTimeout(t.Context(), longDeadline)
		defer cancel()

		start := time.Now()
		err := limiter.Wait(ctx)
		returnedAt := time.Now()

		require.NoError(t, err)
		assert.Less(t, returnedAt.Sub(start), immediateLimit)
	})

	t.Run("second call waits one interval", func(t *testing.T) {
		t.Parallel()

		limiter := newLimiter(t)

		ctx, cancel := context.WithTimeout(t.Context(), longDeadline)
		defer cancel()

		firstStart := time.Now()
		firstErr := limiter.Wait(ctx)
		firstReturnedAt := time.Now()

		require.NoError(t, firstErr)
		assert.Less(t, firstReturnedAt.Sub(firstStart), immediateLimit)

		secondErr := limiter.Wait(ctx)
		secondReturnedAt := time.Now()

		require.NoError(t, secondErr)
		assertOneIntervalLater(t, firstStart, secondReturnedAt)
	})

	t.Run("refuses a deadline shorter than the wait for its slot and leaves no ticket", func(t *testing.T) {
		t.Parallel()

		limiter := newLimiter(t)

		firstCtx, firstCancel := context.WithTimeout(t.Context(), longDeadline)
		defer firstCancel()

		firstStart := time.Now()

		// Take the head slot.
		require.NoError(t, limiter.Wait(firstCtx))

		shortCtx, shortCancel := context.WithTimeout(t.Context(), shortDeadline)
		defer shortCancel()

		secondStart := time.Now()
		secondErr := limiter.Wait(shortCtx)
		secondReturnedAt := time.Now()

		// ticket context deadline fires before the next possible slot, leading to stepline.ErrDeadlineTooShort.
		require.ErrorIs(t, secondErr, stepline.ErrDeadlineTooShort)
		require.NotErrorIs(t, secondErr, context.DeadlineExceeded)
		assert.Less(t, secondReturnedAt.Sub(secondStart), immediateLimit)

		thirdCtx, thirdCancel := context.WithTimeout(t.Context(), longDeadline)
		defer thirdCancel()

		thirdErr := limiter.Wait(thirdCtx)
		thirdReturnedAt := time.Now()

		require.NoError(t, thirdErr)
		assertOneIntervalLater(t, firstStart, thirdReturnedAt)
	})

	t.Run("after idle time longer than one interval the queue starts from now", func(t *testing.T) {
		t.Parallel()

		limiter := newLimiter(t)

		ctx, cancel := context.WithTimeout(t.Context(), longDeadline)
		defer cancel()

		require.NoError(t, limiter.Wait(ctx))
		time.Sleep(3 * interval)

		secondStart := time.Now()
		secondErr := limiter.Wait(ctx)
		secondReturnedAt := time.Now()

		require.NoError(t, secondErr)
		assert.Less(t, secondReturnedAt.Sub(secondStart), immediateLimit)

		thirdErr := limiter.Wait(ctx)
		thirdReturnedAt := time.Now()

		require.NoError(t, thirdErr)
		assertOneIntervalLater(t, secondStart, thirdReturnedAt)
	})

	t.Run("after idle time shorter than one interval the call waits for the rest of it", func(t *testing.T) {
		t.Parallel()

		limiter := newLimiter(t)

		ctx, cancel := context.WithTimeout(t.Context(), longDeadline)
		defer cancel()

		firstStart := time.Now()

		require.NoError(t, limiter.Wait(ctx))
		time.Sleep(interval / 2)

		secondStart := time.Now()
		err := limiter.Wait(ctx)
		secondReturnedAt := time.Now()

		require.NoError(t, err)
		assertOneIntervalLater(t, firstStart, secondReturnedAt)
		assert.Less(t, secondReturnedAt.Sub(secondStart), interval,
			"the second call must wait only for the rest of the interval, not a full interval")
	})
}

func assertOneIntervalLater(t *testing.T, from, at time.Time) {
	t.Helper()

	elapsed := at.Sub(from)

	assert.GreaterOrEqual(t, elapsed, interval)
	assert.Less(t, elapsed, 2*interval)
}

func assertTwoIntervalsLater(t *testing.T, from, at time.Time) {
	t.Helper()

	elapsed := at.Sub(from)

	assert.GreaterOrEqual(t, elapsed, 2*interval)
	assert.Less(t, elapsed, 3*interval)
}

func newLimiter(t *testing.T, decorators ...func(stepline.Store) stepline.Store) *stepline.Limiter {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: os.Getenv(redisAddrEnv)})

	t.Cleanup(func() { client.Close() })

	warmUpConnections(t, client)

	store, err := redisstore.NewStore(t.Context(), client, "provider-"+rand.Text(), rate, stepline.PerSecond)
	require.NoError(t, err)
	require.Equal(t, interval, store.Interval())

	store = &checkedStore{Store: store, t: t}

	for _, decorate := range decorators {
		store = decorate(store)
	}

	limiter, err := stepline.NewLimiter(store)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = limiter.Shutdown(0)
	})

	return limiter
}

func warmUpConnections(t *testing.T, client *redis.Client) {
	t.Helper()

	first := client.Conn()
	second := client.Conn()

	require.NoError(t, first.Ping(t.Context()).Err())
	require.NoError(t, second.Ping(t.Context()).Err())
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
}
