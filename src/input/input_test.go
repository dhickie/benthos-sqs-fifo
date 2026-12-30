//go:build unit

package sqs_fifo

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnectionTest_ReturnsSuccess_WhenQueueVisibilityTimeoutIsRetrievedSuccessfully(t *testing.T) {
	// Arrange
	input := createInput(t, nil, nil)

	// Act
	res := input.ConnectionTest(t.Context())

	// Assert
	assert.NoError(t, res[0].Err, "The connection test should have been successful")
}

func TestConnectionTest_SetsVisibilityTimeout(t *testing.T) {
	// Arrange
	setupConf := func(config *models.InputConfig) {
		config.VisibilityTimeoutSeconds = 0
	}
	input := createInput(t, setupConf, nil)

	// Act
	input.ConnectionTest(t.Context())

	// Assert
	assert.NotEqual(t, 0, input.conf.VisibilityTimeoutSeconds, "Visibility timeout should have been set")
}

func TestConnectionTest_ReturnsFailure_IfSqsCallFails(t *testing.T) {
	// Arrange
	setupSqs := func(client *mocks.MockSqsClient) {
		client.SetQueueAttributesResponse(nil, errors.New("fail"))
	}
	input := createInput(t, nil, setupSqs)

	// Act
	res := input.ConnectionTest(t.Context())

	// Assert
	assert.Error(t, res[0].Err, "Connection test should have failed")
}

// Also tests Read() and returned ack function
func TestConnect_BuildsApp_AndStartsProcessingAcks(t *testing.T) {
	// Arrange
	setupConf := func(config *models.InputConfig) {
		config.MaxPendingAcks = 1
		config.MaxInFlightMessages = 2
	}
	msgs := test.CreateRawMessages(1, 2)
	setupSqs := func(client *mocks.MockSqsClient) {
		client.SetMessages(msgs)
	}
	input := createInput(t, setupConf, setupSqs)
	t.Cleanup(func() {
		_ = input.Close(t.Context())
	})

	// Act
	cErr := input.Connect(t.Context()) // Connect the input
	if cErr != nil {
		t.Fatal(cErr)
	}
	msg1, ackFunc, rErr1 := input.Read(t.Context()) // Read the first message
	if rErr1 != nil {
		t.Fatal(rErr1)
	}
	aErr := ackFunc(t.Context(), nil) // Ack the message
	if aErr != nil {
		t.Fatal(aErr)
	}
	msg2, ackFunc, rErr2 := input.Read(t.Context()) // Read the second message
	if rErr2 != nil {
		t.Fatal(rErr2)
	}

	// Assert
	msg1Bytes, err := msg1.AsBytes()
	require.NoError(t, err)
	msg2Bytes, err := msg2.AsBytes()
	require.NoError(t, err)

	assert.Equal(t, []byte(*msgs[0].Body), msg1Bytes, "The first message should have been received")
	assert.EqualValues(t, []byte(*msgs[1].Body), msg2Bytes, "The second message should have been received")
}

func TestConnect_BuildsApp_AndStartsProcessingNacks(t *testing.T) {
	// Arrange
	setupConf := func(config *models.InputConfig) {
		config.MaxPendingAcks = 1
		config.MaxProcessingAttempts = 1
	}
	msgs := test.CreateRawMessages(2, 2)
	setupSqs := func(client *mocks.MockSqsClient) {
		client.SetMessages(msgs)
	}
	input := createInput(t, setupConf, setupSqs)
	t.Cleanup(func() {
		_ = input.Close(t.Context())
	})

	// Act
	err := input.Connect(t.Context()) // Connect the input
	require.NoError(t, err)
	msg1, ackFunc, err := input.Read(t.Context()) // Read the first message
	require.NoError(t, err)
	err = ackFunc(t.Context(), errors.New("fail")) // Nack the message
	require.NoError(t, err)
	msg2, ackFunc, err := input.Read(t.Context()) // Read the second message
	require.NoError(t, err)

	// Assert
	msg1GroupId, ok := msg1.MetaGet(metaKeyGroupId)
	assert.True(t, ok, "The first message should have had group ID metadata")
	msg2GroupId, ok := msg2.MetaGet(metaKeyGroupId)
	assert.True(t, ok, "The second message should have had group ID metadata")
	assert.NotEqual(t, msg1GroupId, msg2GroupId, "The first and second message should have been from different group IDs")
}

func TestNext_GetsMessagesWithExpectedMetadata(t *testing.T) {
	// Arrange
	msgs := test.CreateRawMessages(1, 1)
	msgs[0].Attributes[attKeyReceiveCount] = "1"
	testAttributeDataType := "string"
	testAttributeName := "testAttribute"
	testAttributeValue := "value"
	attributes := make(map[string]types.MessageAttributeValue)
	attributes[testAttributeName] = types.MessageAttributeValue{
		DataType:    &testAttributeDataType,
		StringValue: &testAttributeValue,
	}
	msgs[0].MessageAttributes = attributes

	setupSqs := func(client *mocks.MockSqsClient) {
		client.SetMessages(msgs)
	}
	input := createInput(t, nil, setupSqs)
	defer input.Close(t.Context())

	// Act
	err := input.Connect(t.Context()) // Connect the input
	require.NoError(t, err)
	msg, _, err := input.Read(t.Context()) // Read the first message
	require.NoError(t, err)

	// Assert
	expectedAttributes := map[string]string{
		metaKeyMsgId:         *msgs[0].MessageId,
		metaKeyReceiptHandle: *msgs[0].ReceiptHandle,
		metaKeyReceiveCount:  msgs[0].Attributes[attKeyReceiveCount],
		metaKeyGroupId:       msgs[0].Attributes[attKeyGroupId],
	}
	for k, v := range expectedAttributes {
		actual, ok := msg.MetaGet(k)
		assert.True(t, ok)
		assert.Equal(t, v, actual)
	}

	for k, v := range msgs[0].MessageAttributes {
		actual, ok := msg.MetaGet(k)
		assert.True(t, ok)
		assert.Equal(t, *v.StringValue, actual)
	}
}

func createInput(t *testing.T, confFunc func(*models.InputConfig), sqsFunc func(*mocks.MockSqsClient)) *SqsFifoInput {
	config := mocks.NewMockConfig()
	if confFunc != nil {
		confFunc(config)
	}

	client := mocks.NewMockSqsClient()
	if sqsFunc != nil {
		sqsFunc(client)
	}

	logger := test.NewTestLogger(t)
	return NewSqsFifoInput(client, config, logger)
}
