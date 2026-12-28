package tests_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/go-dev-stack/stepline"
)

type checkedStore struct {
	stepline.Store

	t *testing.T
}

func (s *checkedStore) Enqueue(ctx context.Context, budget time.Duration) (stepline.EnqueueResult, bool, error) {
	result, ok, err := s.Store.Enqueue(ctx, budget)

	if ok && err == nil {
		assert.Positive(s.t, result.Ticket, "Enqueue: ticket number must be above zero, got %+v", result)
		assert.GreaterOrEqual(s.t, result.Wait, time.Duration(0), "Enqueue: wait must not be negative, got %+v", result)
	} else {
		assert.Zero(s.t, result, "Enqueue: result must be zero when ok is %t and err is %v, got %+v", ok, err, result)
	}

	return result, ok, err
}

func (s *checkedStore) Cancel(ctx context.Context, tickets ...int64) error {
	assertStrictlyAscending(s.t, "Cancel", tickets)

	return s.Store.Cancel(ctx, tickets...)
}

func (s *checkedStore) Subscribe(ctx context.Context) (<-chan *stepline.CancelEvent, error) {
	events, err := s.Store.Subscribe(ctx)
	if err != nil {
		return events, err
	}

	checked := make(chan *stepline.CancelEvent)

	go s.forward(events, checked)

	return checked, nil
}

func (s *checkedStore) forward(events <-chan *stepline.CancelEvent, checked chan<- *stepline.CancelEvent) {
	defer close(checked)

	var previous *stepline.CancelEvent

	for event := range events {
		assertStrictlyAscending(s.t, "Subscribe", event.Tickets)

		if previous != nil {
			assert.Equal(s.t, previous.Version+1, event.Version,
				"Subscribe: version must grow by one, got %d after %d", event.Version, previous.Version)
		}

		previous = event

		checked <- event
	}
}

func assertStrictlyAscending(t *testing.T, method string, tickets []int64) {
	t.Helper()

	for i := 1; i < len(tickets); i++ {
		if tickets[i] <= tickets[i-1] {
			assert.Fail(t, fmt.Sprintf("%s: ticket numbers must be strictly ascending, got %v", method, tickets))

			return
		}
	}
}
