package components

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"testing"
	"time"
	"uuid"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
)

func TestRefresher_IgnoresMessages_WithLongTimeLeftOnDeadline(t *testing.T) {
	// Arrange
	refresher := NewRefresher(10)
	sqsMsg := models.SqsMessage{
		Deadline: time.Now().Add(time.Duration(9) * time.Second),
	}
	msg := flow.NewMessage(sqsMsg)
	hCtx := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")

	// Act
	res := refresher.CheckDeadline(nil, hCtx, msg)

	// Assert
	assert.Nil(t, res)
}

func TestRefresher_ReturnsMessages_WithShortTimeLeftOnDeadline(t *testing.T) {
	// Arrange
	refresher := NewRefresher(10)
	messageId := uuid.New().String()
	sqsMsg := models.SqsMessage{
		Deadline: time.Now().Add(time.Duration(1) * time.Second),
		Msg: types.Message{
			MessageId: &messageId,
		},
	}
	msg := flow.NewMessage(sqsMsg)
	hCtx := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")

	// Act
	res := refresher.CheckDeadline(nil, hCtx, msg)

	// Assert
	assert.NotNil(t, res)
	assert.NoError(t, res.Error())
	assert.Len(t, res.Results(), 1)
	assert.Equal(t, sqsMsg, res.Results()[0])
}
