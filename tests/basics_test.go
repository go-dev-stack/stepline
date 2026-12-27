package tests_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-dev-stack/stepline"
	"github.com/go-dev-stack/stepline/store/redisstore"
)

const (
	rate     = 10
	interval = 100 * time.Millisecond

	longDeadline  = 5 * time.Second
	shortDeadline = 10 * time.Millisecond
)

func TestWaitIdleReturnsImmediately(t *testing.T) {
	t.Parallel()

	limiter := newLimiter(t)

	ctx, cancel := context.WithTimeout(t.Context(), longDeadline)

	defer cancel()

	start := time.Now()
	err := limiter.Wait(ctx)
	elapsed := time.Since(start)

	require.NoError(t, err)
	assert.Less(t, elapsed, interval)
}

func TestWaitErrDeadlineTooShort(t *testing.T) {
	t.Parallel()

	limiter := newLimiter(t)

	firstCtx, firstCancel := context.WithTimeout(t.Context(), longDeadline)

	defer firstCancel()

	// Take the head slot.
	require.NoError(t, limiter.Wait(firstCtx))

	shortCtx, shortCancel := context.WithTimeout(t.Context(), shortDeadline)

	defer shortCancel()

	start := time.Now()
	err := limiter.Wait(shortCtx)
	elapsed := time.Since(start)

	// deadline=10ms < interval=100ms
	require.ErrorIs(t, err, stepline.ErrDeadlineTooShort)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, interval)
}

func TestWaitErrNoDeadline(t *testing.T) {
	t.Parallel()

	limiter := newLimiter(t)

	ctx := context.WithoutCancel(t.Context())

	start := time.Now()
	err := limiter.Wait(ctx)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, stepline.ErrNoDeadline)
	assert.Less(t, elapsed, interval)
}

func newLimiter(t *testing.T) *stepline.Limiter {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})

	t.Cleanup(func() { client.Close() })

	store, err := redisstore.NewStore(t.Context(), client, "provider", rate, stepline.PerSecond)
	require.NoError(t, err)
	require.Equal(t, interval, store.Interval())

	limiter, err := stepline.NewLimiter(store)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = limiter.Shutdown(0)
	})

	return limiter
}
