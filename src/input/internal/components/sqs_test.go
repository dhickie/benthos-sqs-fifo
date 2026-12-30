package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
)

func TestReceiveMessages_ReturnsMessagesFetchedFromSqsAsSuccesses(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(2, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateReceiveInput(2)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 2)
	for i, v := range res {
		assert.NoError(t, v.Error())
		assert.NotNil(t, res[i].Results())
		assert.Len(t, res[i].Results(), 1)
		assert.Equal(t, msgs[i], res[i].Results()[0].Msg)
	}
}

func TestReceiveMessages_ReturnsUnavailableMessagesAsErrors(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(2, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateReceiveInput(3)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 3)
	assert.Error(t, res[2].Error())
}

func TestReceiveMessages_ReturnsNil_IfAppIsStopping(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(1, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	lifetime.SetStopping()
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateReceiveInput(1)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.Nil(t, res)
}

func TestReceiveMessages_ReturnsNil_IfAppBeginsStoppingWhileWaitingForSqs(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(1, 1)
	started := make(chan struct{}, 1)
	cont := make(chan struct{}, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)
	rawClient.SetReceiveMessageCallback(func(_ context.Context, _ *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) {
		close(started)
		<-cont
	})

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateReceiveInput(1)

	client := NewSqsClient(rawClient, config)

	// Act
	go func() {
		<-started
		lifetime.SetStopping()
		close(cont)
	}()
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.Nil(t, res)
}

func TestDeleteMessages_ReturnsMessagesAsSuccesses_ForSuccessfulDeletes(t *testing.T) {
	// Arrange
	rawClient := mocks.NewMockSqsClient()

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")
	input := CreateMessageInput(2)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.DeleteMessages(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 2)
	for i, v := range res {
		assert.NoError(t, v.Error())
		assert.NotNil(t, res[i].Results())
		assert.Len(t, res[i].Results(), 1)
		assert.Equal(t, input[i].Value().Msg, res[i].Results()[0].Msg)
	}
}

func TestDeleteMessages_ReturnsErrors_ForUnsuccessfulDeletes(t *testing.T) {
	// Arrange
	rawClient := mocks.NewMockSqsClient()
	err := errors.New("uh oh")
	rawClient.SetDeleteMessageBatchError(err)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")
	input := CreateMessageInput(2)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.DeleteMessages(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 2)
	for _, v := range res {
		assert.Error(t, v.Error())
		assert.Equal(t, err, v.Error())
	}
}

func TestChangeMessageVisibility_ReturnsMessagesAsSuccesses_ForSuccessfulUpdates(t *testing.T) {
	// Arrange
	rawClient := mocks.NewMockSqsClient()

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")
	input := CreateMessageInput(2)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.SetMessageVisibility(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 2)
	for i, v := range res {
		assert.NoError(t, v.Error())
		assert.NotNil(t, res[i].Results())
		assert.Len(t, res[i].Results(), 1)
		assert.Equal(t, input[i].Value().Msg, res[i].Results()[0].Msg)
	}
}

func TestChangeMessageVisibility_ReturnsErrors_ForUnsuccessfulUpdates(t *testing.T) {
	// Arrange
	rawClient := mocks.NewMockSqsClient()
	err := errors.New("uh oh")
	rawClient.SetChangeMessageVisibilityBatchError(err)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[models.SqsMessage, models.SqsMessage]("", "")
	input := CreateMessageInput(2)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.SetMessageVisibility(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 2)
	for _, v := range res {
		assert.Error(t, v.Error())
		assert.Equal(t, err, v.Error())
	}
}

func CreateReceiveInput(numMsgs int) []*flow.Message[struct{}] {
	msgs := make([]*flow.Message[struct{}], numMsgs)

	for i := range numMsgs {
		msgs[i] = flow.NewMessage(struct{}{})
	}

	return msgs
}

func CreateMessageInput(numMsgs int) []*flow.Message[models.SqsMessage] {
	sqsMsgs := test.CreateMessages(numMsgs, 1)
	msgs := make([]*flow.Message[models.SqsMessage], numMsgs)

	for i := range numMsgs {
		msgs[i] = flow.NewMessage(*sqsMsgs[i])
	}

	return msgs
}
