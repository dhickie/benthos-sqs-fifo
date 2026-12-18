package mocks

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/mock"
)

type MockSqsClient struct {
	mock.Mock
}

func (m *MockSqsClient) GetQueueAttributes(ctx context.Context, params *sqs.GetQueueAttributesInput, optFns ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	args := m.Called(ctx, params, optFns)

	result := args.Get(0)
	if result == nil {
		return nil, args.Error(1)
	}

	return result.(*sqs.GetQueueAttributesOutput), args.Error(1)
}

func (m *MockSqsClient) ReceiveMessage(ctx context.Context, params *sqs.ReceiveMessageInput, optFns ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	args := m.Called(ctx, params, optFns)

	result := args.Get(0)
	if result == nil {
		return nil, args.Error(1)
	}

	return result.(*sqs.ReceiveMessageOutput), args.Error(1)
}

func (m *MockSqsClient) DeleteMessageBatch(ctx context.Context, params *sqs.DeleteMessageBatchInput, optFns ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	args := m.Called(ctx, params, optFns)

	result := args.Get(0)
	if result == nil {
		return nil, args.Error(1)
	}

	return result.(*sqs.DeleteMessageBatchOutput), args.Error(1)
}

func (m *MockSqsClient) ChangeMessageVisibilityBatch(ctx context.Context, params *sqs.ChangeMessageVisibilityBatchInput, optFns ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	args := m.Called(ctx, params, optFns)

	result := args.Get(0)
	if result == nil {
		return nil, args.Error(1)
	}

	return result.(*sqs.ChangeMessageVisibilityBatchOutput), args.Error(1)
}

func (m *MockSqsClient) EmptyReceiveOutput() *sqs.ReceiveMessageOutput {
	return &sqs.ReceiveMessageOutput{
		Messages: make([]types.Message, 0),
	}
}
