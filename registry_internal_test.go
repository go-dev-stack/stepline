package stepline

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRegistry(t *testing.T) {
	t.Parallel()

	t.Run("a ticket that got its reply after earlier tickets left still gets a cancel event", func(t *testing.T) {
		t.Parallel()

		reg := &registry{interval: time.Second}

		fired := reg.registerPending()
		reg.promote(fired, EnqueueResult{Ticket: 1, Wait: time.Hour})
		reg.remove(fired)

		waiting := reg.registerPending()
		reg.promote(waiting, EnqueueResult{Ticket: 3, Wait: time.Hour})

		dueAtBefore := waiting.dueAt

		notified, skipped := reg.applyCancel(&CancelEvent{Version: 1, Tickets: []int64{2}})

		assert.Equal(t, 1, notified)
		assert.Zero(t, skipped)
		assert.Equal(t, time.Second, dueAtBefore.Sub(waiting.dueAt))
	})
}
