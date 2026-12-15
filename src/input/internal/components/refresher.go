package components

import (
	"context"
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
	_ context.Context,
	c flow.HandlerContext[*models.SqsMessage, *models.VisibilityRequest],
	msg *flow.Message[*models.SqsMessage]) *flow.HandlerResult[*models.VisibilityRequest] {

	sqsMessage := msg.Value()
	if time.Until(sqsMessage.Deadline) < r.refreshTime {
		request := &models.VisibilityRequest{
			Msg:         sqsMessage,
			NewDeadline: int32(r.visibilityDeadlineSeconds),
		}
		return c.Success(msg, request)
	}

	// Don't do anything if we don't need to refresh yet
	return nil
}
