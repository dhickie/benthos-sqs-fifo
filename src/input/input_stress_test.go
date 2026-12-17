//go:build stress

package sqs_fifo

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/mocks"
	"fmt"
	"strconv"
	"time"

	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/mock"
)

const (
	NumMessages      = 5000
	RandSeed         = 0 // Value of 0 means use fresh random data
	MinPerGroup      = 1
	MaxPerGroup      = 10
	ConcurrentGroups = 10
	MinSqsLatencyMs  = 10
	MaxSqsLatencyMs  = 100
)

var testData []types.Message
var nextMessageIndex int = 0
var rng = test.NewRng(RandSeed)

func TestInput_UnderHighLoad(t *testing.T) {
	generateStressTestData()
	input := createStressTestInput()
	cErr := input.Connect(t.Context())
	if cErr != nil {
		t.Error(cErr)
	}
	defer input.Close(t.Context())

	t.Log("Starting")
	start := time.Now()

	logInterval := NumMessages / 10
	for i := range NumMessages {
		_, ackFunc, rErr := input.Read(t.Context())
		if rErr != nil {
			t.Fatal(rErr)
		}

		aErr := ackFunc(t.Context(), nil)
		if aErr != nil {
			t.Fatal(aErr)
		}

		if i%logInterval == 0 {
			t.Log("Processed msg " + strconv.Itoa(i) + " of " + strconv.Itoa(NumMessages) + " messages")
		}
	}

	elapsed := time.Since(start)

	fmt.Println("Total time: " + elapsed.String())
	fmt.Println("Avg time per msg: " + (elapsed / NumMessages).String())
	fmt.Printf("Processing rate per second: %v\n", float64(NumMessages)/elapsed.Seconds())
}

func generateStressTestData() {
	testData = make([]types.Message, 0, NumMessages)
	groups := make([][]types.Message, ConcurrentGroups)
	for i := range groups {
		nMsgs := rng.RandRange(MinPerGroup, MaxPerGroup)
		groups[i] = test.CreateRawMessages(1, nMsgs)
	}

	nextGroup := 0
	for {
		testData = append(testData, groups[nextGroup][0])

		if len(testData) == NumMessages {
			break
		}

		if len(groups[nextGroup]) == 1 {
			nMsgs := rng.RandRange(MinPerGroup, MaxPerGroup)
			groups[nextGroup] = test.CreateRawMessages(1, nMsgs)
		} else {
			groups[nextGroup] = groups[nextGroup][1:]
		}

		if nextGroup == ConcurrentGroups-1 {
			nextGroup = 0
		} else {
			nextGroup++
		}
	}
}

func createStressTestInput() *SqsFifoInput {
	config := &models.InputConfig{
		QueueUrl:                 "",
		BaseEndpoint:             "",
		VisibilityTimeoutSeconds: 30,
		MinReceiveBatchSize:      5,
		MaxReceiveBatchSize:      10,
		MaxInFlightMessages:      30,
		MaxProcessingAttempts:    3,
		MaxPendingAcks:           10,
	}

	var rCall *mock.Call
	rCallback := func(args mock.Arguments) {
		params := args.Get(1).(*sqs.ReceiveMessageInput)
		n := int(params.MaxNumberOfMessages)
		remaining := len(testData) - nextMessageIndex
		if n > remaining {
			n = remaining
		}
		nextMsgs := testData[nextMessageIndex : nextMessageIndex+n]
		nextMessageIndex += n
		output := &sqs.ReceiveMessageOutput{
			Messages: nextMsgs,
		}
		rCall.ReturnArguments = mock.Arguments{output, nil}

		latency := rng.RandRange(MinSqsLatencyMs, MaxSqsLatencyMs)
		rCall.After(time.Duration(latency) * time.Millisecond)
	}

	var dCall *mock.Call
	dCallback := func(args mock.Arguments) {
		input := args.Get(1).(*sqs.DeleteMessageBatchInput)
		n := len(input.Entries)

		successful := make([]types.DeleteMessageBatchResultEntry, 0, n)
		for _, v := range input.Entries {
			result := types.DeleteMessageBatchResultEntry{
				Id: v.Id,
			}
			successful = append(successful, result)
		}
		output := &sqs.DeleteMessageBatchOutput{
			Successful: successful,
			Failed:     make([]types.BatchResultErrorEntry, 0),
		}

		dCall.ReturnArguments = mock.Arguments{output, nil}

		latency := rng.RandRange(MinSqsLatencyMs, MaxSqsLatencyMs)
		dCall.After(time.Duration(latency) * time.Millisecond)
	}

	var vCall *mock.Call
	vCallback := func(args mock.Arguments) {
		input := args.Get(1).(*sqs.ChangeMessageVisibilityBatchInput)
		n := len(input.Entries)

		successful := make([]types.ChangeMessageVisibilityBatchResultEntry, 0, n)
		for _, v := range input.Entries {
			result := types.ChangeMessageVisibilityBatchResultEntry{
				Id: v.Id,
			}
			successful = append(successful, result)
		}
		output := &sqs.ChangeMessageVisibilityBatchOutput{
			Successful: successful,
			Failed:     make([]types.BatchResultErrorEntry, 0),
		}

		vCall.ReturnArguments = mock.Arguments{output, nil}

		latency := rng.RandRange(MinSqsLatencyMs, MaxSqsLatencyMs)
		vCall.After(time.Duration(latency) * time.Millisecond)
	}

	getQueueAttributesResult := &sqs.GetQueueAttributesOutput{
		Attributes: make(map[string]string),
	}
	getQueueAttributesResult.Attributes[string(types.QueueAttributeNameVisibilityTimeout)] = strconv.Itoa(30)

	client := new(mocks.MockSqsClient)
	rCall = client.On("ReceiveMessage", mock.Anything, mock.Anything, mock.Anything).Run(rCallback).Return(nil, nil)
	dCall = client.On("DeleteMessageBatch", mock.Anything, mock.Anything, mock.Anything).Run(dCallback).Return(nil, nil)
	vCall = client.On("ChangeMessageVisibilityBatch", mock.Anything, mock.Anything, mock.Anything).Run(vCallback).Return(nil, nil)
	client.On("GetQueueAttributes", mock.Anything, mock.Anything, mock.Anything).Return(getQueueAttributesResult, nil)

	return NewSqsFifoInput(client, config, nil)
}
