package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
)

func TestSqsClient_ReturnsMessagesFetchedFromSqsAsSuccesses(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(2, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateInput(2)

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

func TestSqsClient_ReturnsUnavailableMessagesAsErrors(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(2, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateInput(3)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.NotNil(t, res)
	assert.Len(t, res, 3)
	assert.Error(t, res[2].Error())
}

func TestSqsClient_ReturnsNil_IfAppIsStopping(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(1, 1)
	rawClient := mocks.NewMockSqsClient()
	rawClient.SetMessages(msgs)

	config := mocks.NewMockConfig()

	lifetime := flow.NewLifetime(t.Context())
	lifetime.SetStopping()
	hc := flow.NewHandlerContext[struct{}, models.SqsMessage]("", "")
	input := CreateInput(1)

	client := NewSqsClient(rawClient, config)

	// Act
	res := client.ReceiveMessages(lifetime, hc, input)

	// Assert
	assert.Nil(t, res)
}

func TestSqsClient_ReturnsNil_IfAppBeginsStoppingWhileWaitingForSqs(t *testing.T) {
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
	input := CreateInput(1)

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

func CreateInput(numMsgs int) []*flow.Message[struct{}] {
	msgs := make([]*flow.Message[struct{}], numMsgs)
	for i := range numMsgs {
		msgs[i] = flow.NewMessage(struct{}{})
	}
	return msgs
}
