package mocks

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"

	"github.com/stretchr/testify/mock"
)

type MockSqsClient struct {
	mock.Mock
}

func (m *MockSqsClient) GetQueueVisibilityTimeout(ctx context.Context) (int, error) {
	args := m.Called(ctx)
	return args.Get(0).(int), args.Error(1)
}

func (m *MockSqsClient) ReceiveMessages(
	ctx context.Context,
	hc flow.HandlerContext[struct{}, *models.SqsMessage],
	msgs []*flow.Message[struct{}]) []*flow.HandlerResult[*models.SqsMessage] {

	args := m.Called(ctx, hc, msgs)
	return args.Get(0).([]*flow.HandlerResult[*models.SqsMessage])
}

func (m *MockSqsClient) DeleteMessages(
	ctx context.Context,
	hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage] {

	args := m.Called(ctx, hc, msgs)
	return args.Get(0).([]*flow.HandlerResult[*models.SqsMessage])
}

func (m *MockSqsClient) SetMessageVisibility(
	ctx context.Context,
	hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage] {

	args := m.Called(ctx, hc, msgs)
	return args.Get(0).([]*flow.HandlerResult[*models.SqsMessage])
}

func (m *MockSqsClient) ResetMessageVisibility(
	ctx context.Context,
	hc flow.EndHandlerContext[*models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.EndHandlerResult {

	args := m.Called(ctx, hc, msgs)
	return args.Get(0).([]*flow.EndHandlerResult)
}

func (m *MockSqsClient) ResetGroupVisibility(
	ctx context.Context,
	hc flow.HandlerContext[[]*models.SqsMessage, struct{}],
	msg *flow.Message[[]*models.SqsMessage]) *flow.HandlerResult[struct{}] {

	args := m.Called(ctx, hc, msg)
	return args.Get(0).(*flow.HandlerResult[struct{}])
}
