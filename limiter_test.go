package stepline_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-dev-stack/stepline"
)

func TestWait(t *testing.T) {
	t.Parallel()

	t.Run("returns ErrNoDeadline for a ctx without a deadline and requests no ticket in Store", func(t *testing.T) {
		t.Parallel()

		store := &fakeStore{}
		limiter := newFakeLimiter(t, store)

		err := limiter.Wait(context.WithoutCancel(t.Context()))

		require.ErrorIs(t, err, stepline.ErrNoDeadline)
		assert.Zero(t, store.enqueueCalls.Load())
	})

	t.Run("returns ctx.Err() for a cancelled ctx and requests no ticket in Store", func(t *testing.T) {
		t.Parallel()

		store := &fakeStore{}
		limiter := newFakeLimiter(t, store)

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		cancel()

		err := limiter.Wait(ctx)

		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, store.enqueueCalls.Load())
	})
}

func newFakeLimiter(t *testing.T, store *fakeStore) *stepline.Limiter {
	t.Helper()

	limiter, err := stepline.NewLimiter(store)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = limiter.Shutdown(0)
	})

	return limiter
}

type fakeStore struct {
	enqueueCalls atomic.Int64
}

func (s *fakeStore) Enqueue(context.Context, time.Duration) (stepline.EnqueueResult, bool, error) {
	s.enqueueCalls.Add(1)

	return stepline.EnqueueResult{}, false, nil
}

func (s *fakeStore) Cancel(context.Context, ...int64) error {
	return nil
}

func (s *fakeStore) Subscribe(ctx context.Context) (<-chan *stepline.CancelEvent, error) {
	events := make(chan *stepline.CancelEvent)

	context.AfterFunc(ctx, func() { close(events) })

	return events, nil
}

func (s *fakeStore) Interval() time.Duration {
	return time.Second
}
