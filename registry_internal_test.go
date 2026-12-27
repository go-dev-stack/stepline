package stepline

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRegistry(t *testing.T) {
	t.Parallel()

	t.Run("a ticket that got its reply after earlier tickets left still gets a cancel event", func(t *testing.T) {
		t.Parallel()

		reg := &registry{}

		fired := reg.registerPending()
		reg.promote(fired, 1, 0)
		reg.remove(fired)

		waiting := reg.registerPending()
		reg.promote(waiting, 3, 0)

		notified, skipped := reg.applyCancel(&CancelEvent{Version: 1, Tickets: []int64{2}})

		assert.Equal(t, 1, notified)
		assert.Zero(t, skipped)
		assert.Equal(t, int64(1), waiting.pending.Load())
		assert.Len(t, waiting.notify, 1)
	})
}
