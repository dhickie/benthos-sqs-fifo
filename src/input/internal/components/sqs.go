package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const maxWaitTime = 20

type ISqsClient interface {
	GetQueueVisibilityTimeout(ctx context.Context) (int, error)
	ReceiveMessages(
		ctx context.Context,
		hc flow.HandlerContext[struct{}, *models.SqsMessage],
		msgs []*flow.Message[struct{}]) []*flow.HandlerResult[*models.SqsMessage]
	DeleteMessages(
		ctx context.Context,
		hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
		msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage]
	SetMessageVisibility(
		ctx context.Context,
		hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
		msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage]
	ResetMessageVisibility(
		ctx context.Context,
		hc flow.EndHandlerContext[*models.SqsMessage],
		msgs []*flow.Message[*models.SqsMessage]) []*flow.EndHandlerResult
	ResetGroupVisibility(
		ctx context.Context,
		hc flow.HandlerContext[[]*models.SqsMessage, struct{}],
		msg *flow.Message[[]*models.SqsMessage]) *flow.HandlerResult[struct{}]
}

type SqsClient struct {
	client *sqs.Client
	conf   *models.InputConfig
}

func NewSqsClient(client *sqs.Client, conf *models.InputConfig) *SqsClient {
	return &SqsClient{
		client: client,
		conf:   conf,
	}
}

// GetQueueVisibilityTimeout gets the infrastructure configured visibility timeout for the configured queue
func (c *SqsClient) GetQueueVisibilityTimeout(ctx context.Context) (int, error) {
	req := sqs.GetQueueAttributesInput{
		QueueUrl: &c.conf.QueueUrl,
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameVisibilityTimeout,
		},
	}

	res, err := c.client.GetQueueAttributes(ctx, &req)
	if err != nil {
		return 0, err
	}

	attr := res.Attributes[string(types.QueueAttributeNameVisibilityTimeout)]
	i, err := strconv.ParseInt(attr, 10, 32)
	if err != nil {
		return 0, err
	}

	return int(i), nil
}

func (c *SqsClient) ReceiveMessages(
	ctx context.Context,
	hc flow.HandlerContext[struct{}, *models.SqsMessage],
	msgs []*flow.Message[struct{}]) []*flow.HandlerResult[*models.SqsMessage] {

	// Get a batch of messages from the queue
	req := sqs.ReceiveMessageInput{
		QueueUrl:            &c.conf.QueueUrl,
		MaxNumberOfMessages: int32(len(msgs)),
		MessageAttributeNames: []string{
			"All",
		},
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			"All",
		},
		WaitTimeSeconds: maxWaitTime,
	}

	res, err := c.client.ReceiveMessage(ctx, &req)
	if err != nil {
		// Return all failures if the request failed for some reason
		return hc.Errors(msgs, err)
	}

	// Add returned messages as successes
	results := make([]*flow.HandlerResult[*models.SqsMessage], 0, len(msgs))
	for i, v := range res.Messages {
		msg := models.NewSqsMessage(v, c.conf.VisibilityTimeoutSeconds)
		results = append(results, hc.Success(msgs[i], msg))
	}

	// For any input messages that didn't result in a message from SQS, return an error so that
	// we try again
	for i := len(results); i < len(msgs); i++ {
		err := errors.New("No message returned for request")
		results = append(results, hc.Error(msgs[i], err))
	}

	return results
}

func (c *SqsClient) DeleteMessages(
	ctx context.Context,
	hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage] {

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[*string]*flow.Message[*models.SqsMessage])
	for _, v := range msgs {
		msgMap[v.Value().Msg.MessageId] = v
	}

	// Make the request to delete the messages
	req := sqs.DeleteMessageBatchInput{
		QueueUrl: &c.conf.QueueUrl,
		Entries:  make([]types.DeleteMessageBatchRequestEntry, len(msgs)),
	}
	for i, msg := range msgs {
		entry := types.DeleteMessageBatchRequestEntry{
			Id:            msg.Value().Msg.MessageId,
			ReceiptHandle: msg.Value().Msg.ReceiptHandle,
		}
		req.Entries[i] = entry
	}

	res, err := c.client.DeleteMessageBatch(ctx, &req)
	if err != nil {
		return hc.Errors(msgs, err)
	}

	// Build the handler result objects based on successful and unsuccessful deletes
	results := make([]*flow.HandlerResult[*models.SqsMessage], 0, len(msgs))
	for _, v := range res.Successful {
		inputMsg := msgMap[v.Id]
		results = append(results, hc.Success(inputMsg, inputMsg.Value()))
	}

	for _, v := range res.Failed {
		inputMsg := msgMap[v.Id]
		err := errors.New(*v.Message)
		results = append(results, hc.Error(inputMsg, err))
	}

	return results
}

func (c *SqsClient) SetMessageVisibility(
	ctx context.Context,
	hc flow.HandlerContext[*models.SqsMessage, *models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.HandlerResult[*models.SqsMessage] {

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[*string]*flow.Message[*models.SqsMessage])
	for _, v := range msgs {
		msgMap[v.Value().Msg.MessageId] = v
	}

	requests := make([]*models.SqsMessage, 0, len(msgs))
	for _, v := range msgs {
		request := v.Value()
		requests = append(requests, request)
	}

	res, err := c.setVisibility(ctx, requests, c.conf.VisibilityTimeoutSeconds)
	if err != nil {
		return hc.Errors(msgs, err)
	}

	// Build the handler result objects based on successful and unsuccessful deletes
	results := make([]*flow.HandlerResult[*models.SqsMessage], 0, len(msgs))
	for _, v := range res.Successful {
		inputMsg := msgMap[v.Id]
		newDeadlineDuration := time.Duration(c.conf.VisibilityTimeoutSeconds) * time.Second
		inputMsg.Value().Deadline = time.Now().Add(newDeadlineDuration)
		result := hc.Success(inputMsg, inputMsg.Value())
		results = append(results, result)
	}

	for _, v := range res.Failed {
		inputMsg := msgMap[v.Id]
		err := errors.New(*v.Message)
		result := hc.Error(inputMsg, err)
		results = append(results, result)
	}

	return results
}

func (c *SqsClient) ResetMessageVisibility(
	ctx context.Context,
	hc flow.EndHandlerContext[*models.SqsMessage],
	msgs []*flow.Message[*models.SqsMessage]) []*flow.EndHandlerResult {

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[*string]*flow.Message[*models.SqsMessage])
	for _, v := range msgs {
		msgMap[v.Value().Msg.MessageId] = v
	}

	requests := make([]*models.SqsMessage, 0, len(msgs))
	for _, v := range msgs {
		request := v.Value()
		requests = append(requests, request)
	}
	res, err := c.setVisibility(ctx, requests, 0)
	if err != nil {
		return hc.Errors(msgs, err)
	}

	// Build the handler result for the ones which failed
	results := make([]*flow.EndHandlerResult, 0, len(res.Failed))
	for _, v := range res.Failed {
		inputMsg := msgMap[v.Id]
		err := errors.New(*v.Message)
		result := hc.Error(inputMsg, err)
		results = append(results, result)
	}

	return results
}

// ResetGroupVisibility accepts a collection of messages from the same group, and performs a best
// effort attempt at setting their visibility to 0. Failures are ignored.
// Passes on empty messages to the receive flow for receiving new messages.
func (c *SqsClient) ResetGroupVisibility(
	ctx context.Context,
	hc flow.HandlerContext[[]*models.SqsMessage, struct{}],
	msg *flow.Message[[]*models.SqsMessage]) *flow.HandlerResult[struct{}] {

	groupMsgs := msg.Value()
	requests := make([]*models.SqsMessage, 0, len(groupMsgs))
	for _, v := range groupMsgs {
		request := v
		requests = append(requests, request)
	}

	chunks := slices.Chunk(requests, 10)
	for v := range chunks {
		_, err := c.setVisibility(ctx, v, 0)
		if err != nil {
			// Context cancelled, return the error
			return hc.Error(msg, err)
		}
	}

	nextMsgs := make([]struct{}, len(groupMsgs))
	return hc.Success(msg, nextMsgs...)
}

func (c *SqsClient) setVisibility(
	ctx context.Context,
	msgs []*models.SqsMessage,
	visibilityDeadline int) (*sqs.ChangeMessageVisibilityBatchOutput, error) {

	// Make the request to change the visibility
	req := sqs.ChangeMessageVisibilityBatchInput{
		QueueUrl: &c.conf.QueueUrl,
		Entries:  []types.ChangeMessageVisibilityBatchRequestEntry{},
	}
	for _, msg := range msgs {
		entry := types.ChangeMessageVisibilityBatchRequestEntry{
			Id:                msg.Msg.MessageId,
			ReceiptHandle:     msg.Msg.ReceiptHandle,
			VisibilityTimeout: int32(visibilityDeadline),
		}
		req.Entries = append(req.Entries, entry)
	}

	res, err := c.client.ChangeMessageVisibilityBatch(ctx, &req)
	return res, err
}
