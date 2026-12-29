package components

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"time"
)

// Refresher is the component responsible for checking whether a message is in need of having its
// visibility deadline refreshed while it sits in the buffer waiting to be received from the input.
type Refresher struct {
	visibilityDeadlineSeconds int
	refreshTime               time.Duration
}

// NewRefresher returns a new Refresher instance configured with the provided visibility deadline
// for messages received from the SQS queue.
func NewRefresher(visibilityDeadlineSeconds int) *Refresher {
	t := (time.Duration(visibilityDeadlineSeconds) * time.Second) / 2
	return &Refresher{
		visibilityDeadlineSeconds: visibilityDeadlineSeconds,
		refreshTime:               t,
	}
}

// CheckDeadline is the handler that checks whether the received message needs to have its
// visibility deadline refreshed, and sends the message on to the next handler if it does.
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
