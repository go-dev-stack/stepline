package tests_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-dev-stack/stepline"
)

type enqueueSignalStore struct {
	stepline.Store

	enqueued chan struct{}
}

func (s *enqueueSignalStore) Enqueue(ctx context.Context, budget time.Duration) (stepline.EnqueueResult, bool, error) {
	result, ok, err := s.Store.Enqueue(ctx, budget)

	s.enqueued <- struct{}{}

	return result, ok, err
}

type waitReturn struct {
	err error
	at  time.Time
}

func TestCancel(t *testing.T) {
	t.Parallel()

	t.Run("a cancelled ticket lets the tickets behind it move one slot up", func(t *testing.T) {
		t.Parallel()

		enqueued := make(chan struct{}, 4)
		limiter := newLimiter(t, func(store stepline.Store) stepline.Store {
			return &enqueueSignalStore{Store: store, enqueued: enqueued}
		})

		ctx, cancel := context.WithTimeout(t.Context(), longDeadline)
		defer cancel()

		ctxA, cancelA := context.WithCancel(ctx)
		defer cancelA()

		start := time.Now()

		require.NoError(t, limiter.Wait(ctx))
		<-enqueued

		enqueue := func(ctx context.Context) <-chan waitReturn {
			returned := make(chan waitReturn, 1)

			go func() {
				err := limiter.Wait(ctx)
				returnedAt := time.Now()

				returned <- waitReturn{err: err, at: returnedAt}
			}()

			<-enqueued

			return returned
		}

		returnedA := enqueue(ctxA)
		returnedB := enqueue(ctx)
		returnedC := enqueue(ctx)

		cancelA()

		a := <-returnedA
		b := <-returnedB
		c := <-returnedC

		require.ErrorIs(t, a.err, context.Canceled)
		require.NoError(t, b.err)
		require.NoError(t, c.err)
		assertOneIntervalLater(t, start, b.at)
		assertTwoIntervalsLater(t, start, c.at)
	})
}
