package components

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"time"
)

type Refresher struct {
	visibilityDeadlineSeconds int
	refreshTime               time.Duration
}

func NewRefresher(visibilityDeadlineSeconds int) *Refresher {
	t := (time.Duration(visibilityDeadlineSeconds) * time.Second) / 2
	return &Refresher{
		visibilityDeadlineSeconds: visibilityDeadlineSeconds,
		refreshTime:               t,
	}
}

func (r *Refresher) CheckDeadline(
	_ *flow.Lifetime,
	c flow.HandlerContext[models.SqsMessage, models.SqsMessage],
	msg *flow.Message[models.SqsMessage]) *flow.HandlerResult[models.SqsMessage] {

	logger := c.Logger
	sqsMessage := msg.Value()

	if time.Until(sqsMessage.Deadline) < r.refreshTime {
		logger.Debug("Message requires visibility deadline refresh", "MessageId", *sqsMessage.Msg.MessageId)
		return c.Success(msg, sqsMessage)
	}

	// Don't do anything if we don't need to refresh yet
	return nil
}
