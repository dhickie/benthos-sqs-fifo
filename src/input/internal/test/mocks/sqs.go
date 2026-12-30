package mocks

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/test"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/wait"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type MockSqsClient struct {
	simulateLatency bool
	minLatency      int
	maxLatency      int
	rng             *test.Rng

	receiveMessageCallback func(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options))

	attributes map[string]string

	queueAttributesErr         error
	deleteMessagBatchErr       error
	changeMessageVisibilityErr error

	msgs     []types.Message
	msgsLock sync.Mutex
}

func NewMockSqsClient() *MockSqsClient {
	return &MockSqsClient{
		simulateLatency: false,
		rng:             test.NewRng(0),
		msgs:            make([]types.Message, 0),
		msgsLock:        sync.Mutex{},
	}
}

func (m *MockSqsClient) SimulateLatency(min, max int) {
	m.simulateLatency = true
	m.minLatency = min
	m.maxLatency = max
}

func (m *MockSqsClient) SetQueueAttributesResponse(att map[string]string, err error) {
	m.attributes = att
	m.queueAttributesErr = err
}

func (m *MockSqsClient) SetDeleteMessageBatchError(err error) {
	m.deleteMessagBatchErr = err
}

func (m *MockSqsClient) SetChangeMessageVisibilityBatchError(err error) {
	m.changeMessageVisibilityErr = err
}

func (m *MockSqsClient) SetMessages(msgs []types.Message) {
	m.msgs = msgs
}

func (m *MockSqsClient) SetReceiveMessageCallback(callback func(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options))) {
	m.receiveMessageCallback = callback
}

func (m *MockSqsClient) GetQueueAttributes(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	m.simulateLatencyMaybe(ctx)

	var att map[string]string
	if m.attributes != nil {
		att = m.attributes
	} else {
		att = make(map[string]string)
		att[(string)(types.QueueAttributeNameVisibilityTimeout)] = "30"
	}

	return &sqs.GetQueueAttributesOutput{
		Attributes: att,
	}, m.queueAttributesErr
}

func (m *MockSqsClient) ReceiveMessage(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	m.msgsLock.Lock()

	maxMsgs := params.MaxNumberOfMessages
	var numMsgs int
	if int(maxMsgs) >= len(m.msgs) {
		numMsgs = len(m.msgs)
	} else {
		numMsgs = int(maxMsgs)
	}
	msgs := m.msgs[:numMsgs]
	m.msgs = m.msgs[numMsgs:]

	m.msgsLock.Unlock()

	if m.receiveMessageCallback != nil {
		m.receiveMessageCallback(ctx, params, optFns...)
	}

	if err := m.simulateLatencyMaybe(ctx); err != nil {
		return nil, err
	} else {
		return &sqs.ReceiveMessageOutput{
			Messages: msgs,
		}, nil
	}
}

func (m *MockSqsClient) DeleteMessageBatch(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	successes := make([]types.DeleteMessageBatchResultEntry, 0, len(params.Entries))
	errors := make([]types.BatchResultErrorEntry, 0)

	for _, v := range params.Entries {
		if m.deleteMessagBatchErr == nil {
			result := types.DeleteMessageBatchResultEntry{
				Id: v.Id,
			}
			successes = append(successes, result)
		} else {
			result := types.BatchResultErrorEntry{
				Id:      aws.String(*v.Id),
				Message: aws.String(m.deleteMessagBatchErr.Error()),
			}
			errors = append(errors, result)
		}
	}

	m.simulateLatencyMaybe(ctx)

	return &sqs.DeleteMessageBatchOutput{
		Successful: successes,
		Failed:     errors,
	}, nil
}

func (m *MockSqsClient) ChangeMessageVisibilityBatch(ctx context.Context, params *sqs.ChangeMessageVisibilityBatchInput, optFns ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	successes := make([]types.ChangeMessageVisibilityBatchResultEntry, 0)
	errors := make([]types.BatchResultErrorEntry, 0)

	for _, v := range params.Entries {
		if m.changeMessageVisibilityErr == nil {
			result := types.ChangeMessageVisibilityBatchResultEntry{
				Id: v.Id,
			}
			successes = append(successes, result)
		} else {
			result := types.BatchResultErrorEntry{
				Id:      aws.String(*v.Id),
				Message: aws.String(m.changeMessageVisibilityErr.Error()),
			}
			errors = append(errors, result)
		}
	}

	m.simulateLatencyMaybe(ctx)

	return &sqs.ChangeMessageVisibilityBatchOutput{
		Successful: successes,
		Failed:     errors,
	}, nil
}

func (m *MockSqsClient) simulateLatencyMaybe(ctx context.Context) error {
	if m.simulateLatency {
		latency := m.rng.RandRange(m.minLatency, m.maxLatency)

		return wait.For(ctx, time.Duration(latency)*time.Millisecond)
	} else if err := ctx.Err(); err != nil {
		return err
	}

	return nil
}
