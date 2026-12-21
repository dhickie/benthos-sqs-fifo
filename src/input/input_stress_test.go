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

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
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
		MaxInFlightMessages:      100,
		MaxProcessingAttempts:    3,
		MaxPendingAcks:           10,
	}

	client := mocks.NewMockSqsClient()
	client.SetMessages(testData)
	client.SimulateLatency(MinSqsLatencyMs, MaxSqsLatencyMs)

	return NewSqsFifoInput(client, config, nil)
}
