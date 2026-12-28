package stepline

import "time"

type ticket struct {
	number       int64
	replyVersion int64
	dueAt        time.Time
	timer        *time.Timer
	backlog      []*CancelEvent
	idx          int
}
