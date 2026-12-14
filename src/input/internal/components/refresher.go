package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"time"
)

type Refresher struct {
	refreshTime time.Duration
}

func NewRefresher(visibilityDeadlineSeconds int) *Refresher {
	t := (time.Duration(visibilityDeadlineSeconds) * time.Second) / 2
	return &Refresher{
		refreshTime: t,
	}
}

func (r *Refresher) CheckDeadlines(
	_ context.Context,
	c flow.HandlerContext[models.SqsMessage, models.SqsMessage],
	msgs []*flow.Message[models.SqsMessage]) []*flow.HandlerResult[models.SqsMessage] {

	refreshList := make([]*flow.HandlerResult[models.SqsMessage], 0, len(msgs))
	for _, v := range msgs {
		sqsMessage := v.Value()
		if time.Until(v.Value().Deadline) < r.refreshTime {
			resultMsg := c.Success(v, sqsMessage)
			refreshList = append(refreshList, resultMsg)
		}
	}

	return refreshList
}
