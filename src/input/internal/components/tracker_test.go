package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

var addMsgContext = flow.EndHandlerContext[models.SqsMessage]{}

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
	tracker.AddMessage(nil, addMsgContext, msg)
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

	tracker.AddMessage(nil, addMsgContext, msgs[0])
	tracker.AddMessage(nil, addMsgContext, msgs[1])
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

	tracker.AddMessage(nil, addMsgContext, msg)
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

func TestPurgeGroup_RemovesEntireGroupFromTracker(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	initMsgs := CreateSqsMessages(2)
	nextMsg := CreateSqsMessages(1, func(m *models.SqsMessage) {
		msg := initMsgs[0].Value()
		m.Msg.Attributes["MessageGroupId"] = (&msg).GetGroupId()
	})[0]
	purgeHc := flow.NewHandlerContext[models.SqsMessage, []models.SqsMessage]("", "")

	// Act
	tracker.AddMessage(nil, addMsgContext, initMsgs[0])
	tracker.AddMessage(nil, addMsgContext, initMsgs[1])
	tracker.GetNextMessage(t.Context())
	tracker.PurgeGroup(nil, purgeHc, initMsgs[0])
	tracker.AddMessage(nil, addMsgContext, nextMsg)
	output, err := tracker.GetNextMessage(t.Context())

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, *nextMsg.Value().Msg.MessageId, *output.Msg.MessageId)
}

func TestGetMessageById_ReturnsCorrectMessage(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	addMsgs := CreateSqsMessages(2)
	getMsg := flow.NewMessage(*addMsgs[1].Value().Msg.MessageId)
	hc := flow.NewHandlerContext[string, models.SqsMessage]("", "")

	// Act
	tracker.AddMessage(nil, addMsgContext, addMsgs[0])
	tracker.AddMessage(nil, addMsgContext, addMsgs[1])
	output := tracker.GetMessageById(nil, hc, getMsg)

	// Assert
	assert.NoError(t, output.Error())
	assert.Len(t, output.Results(), 1)
	assert.Equal(t, *addMsgs[1].Value().Msg.Body, *output.Results()[0].Msg.Body)
}

func TestGetMessageById_IgnoresRequest_IfMessageDoesntExist(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	getMsg := flow.NewMessage("messageId")
	hc := flow.NewHandlerContext[string, models.SqsMessage]("", "")

	// Act
	output := tracker.GetMessageById(nil, hc, getMsg)

	// Assert
	assert.Nil(t, output)
}

func TestGetAllMessages_ReturnsAllMessages(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	addMsgs := CreateSqsMessages(2)
	getMsgs := flow.NewMessage(struct{}{})
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")

	// Act
	tracker.AddMessage(nil, addMsgContext, addMsgs[0])
	tracker.AddMessage(nil, addMsgContext, addMsgs[1])
	output := tracker.GetAllMessages(nil, hc, getMsgs)

	// Assert
	assert.NoError(t, output.Error())
	assert.Len(t, output.Results(), 2)
	for i, v := range output.Results() {
		assert.Equal(t, *addMsgs[i].Value().Msg.Body, *v.Msg.Body)
	}
}

func TestAddProcessAttempt_ReturnsMessage_IfMaxAttemptsReached(t *testing.T) {
	// Arrange
	tracker := CreateTracker(func(conf *models.InputConfig) {
		conf.MaxProcessingAttempts = 1
	})
	addMsg := CreateSqsMessages(1)[0]
	processMsg := flow.NewMessage(*addMsg.Value().Msg.MessageId)
	hc := flow.NewHandlerContext[string, models.SqsMessage]("", "")

	// Act
	tracker.AddMessage(nil, addMsgContext, addMsg)
	output := tracker.AddProcessAttempt(nil, hc, processMsg)

	// Assert
	assert.NotNil(t, output)
	assert.NoError(t, output.Error())
	assert.Len(t, output.Results(), 1)
	assert.Equal(t, *addMsg.Value().Msg.MessageId, *output.Results()[0].Msg.MessageId)
}

func TestSetMessageVisibility_UpdatesMessageVisibilityDeadline(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	addMsg := CreateSqsMessages(1)[0]
	updateSqsMsg := addMsg.Value()
	updateSqsMsg.Deadline = updateSqsMsg.Deadline.Add(time.Second)
	updateMsg := flow.NewMessage(updateSqsMsg)
	getMsg := flow.NewMessage(*addMsg.Value().Msg.MessageId)
	getHc := flow.NewHandlerContext[string, models.SqsMessage]("", "")
	updateHc := flow.NewEndHandlerContext[models.SqsMessage]("")

	// Act
	tracker.AddMessage(nil, addMsgContext, addMsg)
	tracker.SetMessageVisibility(nil, updateHc, updateMsg)
	output := tracker.GetMessageById(nil, getHc, getMsg)

	// Assert
	assert.NoError(t, output.Error())
	assert.Len(t, output.Results(), 1)
	assert.Equal(t, updateSqsMsg.Deadline, output.Results()[0].Deadline)
}

func TestSetMessageVisibility_ReturnsNil_IfMessageDoesntExist(t *testing.T) {
	// Arrange
	tracker := CreateTracker()
	updateMsg := CreateSqsMessages(1)[0]
	updateHc := flow.NewEndHandlerContext[models.SqsMessage]("")

	// Act
	output := tracker.SetMessageVisibility(nil, updateHc, updateMsg)

	// Assert
	assert.Nil(t, output)
}

func CreateTracker(confFns ...func(*models.InputConfig)) *Tracker {
	conf := mocks.NewMockConfig()
	for _, v := range confFns {
		v(conf)
	}
	return NewTracker(conf)
}

func CreateSqsMessages(numMsgs int, msgFns ...func(*models.SqsMessage)) []*flow.Message[models.SqsMessage] {
	sqsMsgs := test.CreateMessages(1, numMsgs)
	for _, v := range msgFns {
		for _, w := range sqsMsgs {
			v(w)
		}
	}

	msgs := make([]*flow.Message[models.SqsMessage], numMsgs)

	for i := range numMsgs {
		msgs[i] = flow.NewMessage(*sqsMsgs[i])
	}

	return msgs
}
