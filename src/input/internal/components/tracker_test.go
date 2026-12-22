package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"testing"

	"github.com/stretchr/testify/assert"
)

var emptyContext = flow.EndHandlerContext[models.SqsMessage]{}

func TestGetNextMessage_WaitsForMessageToBecomeAvailable(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	msg := CreateSqsMessages(1)[0]
	var output *models.SqsMessage
	var err error
	cont := make(chan struct{})

	// Act
	go func() {
		output, err = tracker.GetNextMessage(t.Context())
		close(cont)
	}()
	tracker.AddMessage(nil, emptyContext, msg)
	<-cont

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, msg.Value(), *output)
}

func TestGetNextMessage_ReturnsError_IfContextIsCancelledWhileWaiting(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	ctx, cancel := context.WithCancel(t.Context())
	var err error
	cont := make(chan struct{})

	// Act
	go func() {
		_, err = tracker.GetNextMessage(ctx)
		close(cont)
	}()
	cancel()
	<-cont

	// Assert
	assert.Error(t, err)
}

func TestGetNextMessage_ReturnsNextMessageFromGroup_WhenFrontMessageIsRemoved(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	msgs := CreateSqsMessages(2)
	hc := flow.NewHandlerContext[models.SqsMessage, struct{}]("", "")
	var output *models.SqsMessage
	var err error
	cont := make(chan struct{})

	tracker.AddMessage(nil, emptyContext, msgs[0])
	tracker.AddMessage(nil, emptyContext, msgs[1])
	tracker.GetNextMessage(t.Context())

	// Act
	go func() {
		output, err = tracker.GetNextMessage(t.Context())
		close(cont)
	}()
	tracker.RemoveMessage(nil, hc, msgs[0])
	<-cont

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, msgs[1].Value(), *output)
}

func TestGetNextMessage_ReturnsMessageAgain_WhenProcessAttemptAddedWithinLimit(t *testing.T) {
	// Arrange
	tracker := CreateTracker(func(conf *models.InputConfig) {
		conf.MaxProcessingAttempts = 2
	})
	msg := CreateSqsMessages(1)[0]
	strMsg := flow.NewMessage(*msg.Value().Msg.MessageId)
	hc := flow.NewHandlerContext[string, models.SqsMessage]("", "")
	var output *models.SqsMessage
	var err error
	cont := make(chan struct{})

	tracker.AddMessage(nil, emptyContext, msg)
	tracker.GetNextMessage(t.Context())

	// Act
	go func() {
		output, err = tracker.GetNextMessage(t.Context())
		close(cont)
	}()
	tracker.AddProcessAttempt(nil, hc, strMsg)
	<-cont

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, msg.Value().Msg, output.Msg)
}

func CreateTracker(confFns ...func(*models.InputConfig)) *Tracker {
	conf := mocks.NewMockConfig()
	for _, v := range confFns {
		v(conf)
	}
	return NewTracker(conf)
}

func CreateSqsMessages(numMsgs int) []*flow.Message[models.SqsMessage] {
	sqsMsgs := test.CreateMessages(1, numMsgs)
	msgs := make([]*flow.Message[models.SqsMessage], numMsgs)

	for i := range numMsgs {
		msgs[i] = flow.NewMessage(*sqsMsgs[i])
	}

	return msgs
}
