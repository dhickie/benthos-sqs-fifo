package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/interfaces"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const maxWaitTime = 20

// SqsClient is the component responsible for interacting with SQS.
type SqsClient struct {
	client interfaces.ISqsClient
	conf   *models.InputConfig
}

// NewSqsClient returns an SqsClient instance, using the provided internal AWS SQS client and
// input configuration.
func NewSqsClient(client interfaces.ISqsClient, conf *models.InputConfig) *SqsClient {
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

// ReceiveMessages is the batch handler that receives a batch of signals indicating that messages
// should be received from the configured SQS queue.
// The number of signals received is the maximum number of messages that should be received.
// Successfully received messages are sent onto the next handler in the flow.
// If the number of received messages is less than the maximum, the difference is returned as
// errors, allowing them to be retried indefinitely until messages are successfully received.
// If the application is stopped while processing or before processing a batch, the batch is
// abandoned.
func (c *SqsClient) ReceiveMessages(
	lifetime *flow.Lifetime,
	hc flow.HandlerContext[struct{}, models.SqsMessage],
	msgs []*flow.Message[struct{}]) []*flow.HandlerResult[models.SqsMessage] {

	logger := hc.Logger
	if lifetime.IsStopping() || lifetime.IsStopped() {
		logger.Debug("Application is stopping or stopped - abandoning ReceiveMessages handler")
		return nil
	}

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

	res, err := c.client.ReceiveMessage(lifetime.StoppingContext, &req)
	if err != nil && lifetime.StoppingContext.Err() != nil {
		// The application is shutting down, kill the flow prematurely as we haven't created any new work yet
		return nil
	} else if err != nil {
		return hc.Errors(msgs, err)
	}

	// Add returned messages as successes
	results := make([]*flow.HandlerResult[models.SqsMessage], 0, len(msgs))
	for i, v := range res.Messages {
		msg := models.NewSqsMessage(v, c.conf.VisibilityTimeoutSeconds)
		results = append(results, hc.Success(msgs[i], *msg))
	}

	// For any input messages that didn't result in a message from SQS, return an error so that
	// we try again
	for i := len(results); i < len(msgs); i++ {
		err := errors.New("No message returned for request")
		results = append(results, hc.Error(msgs[i], err))
	}

	return results
}

// DeleteMessages is a batch handler that deletes a batch of messages from the configured queue.
func (c *SqsClient) DeleteMessages(
	lifetime *flow.Lifetime,
	hc flow.HandlerContext[models.SqsMessage, models.SqsMessage],
	msgs []*flow.Message[models.SqsMessage]) []*flow.HandlerResult[models.SqsMessage] {

	logger := hc.Logger

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[string]*flow.Message[models.SqsMessage])
	for _, v := range msgs {
		msgMap[*v.Value().Msg.MessageId] = v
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

	res, err := c.client.DeleteMessageBatch(lifetime.StoppedContext, &req)
	if err != nil {
		logger.Warn("Error returned when calling DeleteMessageBatch", "ErrorMessage", err.Error())
		return hc.Errors(msgs, err)
	}

	// Build the handler result objects based on successful and unsuccessful deletes
	results := make([]*flow.HandlerResult[models.SqsMessage], 0, len(msgs))
	for _, v := range res.Successful {
		inputMsg := msgMap[*v.Id]
		sqsMsg := inputMsg.Value()
		results = append(results, hc.Success(inputMsg, sqsMsg))
	}

	for _, v := range res.Failed {
		inputMsg := msgMap[*v.Id]
		err := errors.New(*v.Message)
		results = append(results, hc.Error(inputMsg, err))
	}

	return results
}

// SetMessageVisibility is a batch handler that sets the visibility timeout of a batch of messages
// to the infrastructure configured timeout for the queue.
func (c *SqsClient) SetMessageVisibility(
	lifetime *flow.Lifetime,
	hc flow.HandlerContext[models.SqsMessage, models.SqsMessage],
	msgs []*flow.Message[models.SqsMessage]) []*flow.HandlerResult[models.SqsMessage] {

	logger := hc.Logger

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[string]*flow.Message[models.SqsMessage])
	for _, v := range msgs {
		msgMap[*v.Value().Msg.MessageId] = v
	}

	requests := make([]models.SqsMessage, 0, len(msgs))
	for _, v := range msgs {
		request := v.Value()
		requests = append(requests, request)
	}

	res, err := c.setVisibility(lifetime, requests, c.conf.VisibilityTimeoutSeconds)
	if err != nil {
		logger.Warn("Error returned when calling ChangeMessageVisibilityBatch to set message visibility", "ErrorMessage", err.Error())
		return hc.Errors(msgs, err)
	}

	// Build the handler result objects based on successful and unsuccessful deletes
	results := make([]*flow.HandlerResult[models.SqsMessage], 0, len(msgs))
	for _, v := range res.Successful {
		inputMsg := msgMap[*v.Id]
		sqsMsg := inputMsg.Value()
		newDeadlineDuration := time.Duration(c.conf.VisibilityTimeoutSeconds) * time.Second
		sqsMsg.Deadline = time.Now().Add(newDeadlineDuration)
		result := hc.Success(inputMsg, sqsMsg)
		results = append(results, result)
	}

	for _, v := range res.Failed {
		inputMsg := msgMap[*v.Id]
		err := errors.New(*v.Message)
		result := hc.Error(inputMsg, err)
		results = append(results, result)
	}

	return results
}

// ResetMessageVisibility is the batch handler that resets the visibility timeout of a batch of
// messages to 0, allowing them to be received by other applications.
func (c *SqsClient) ResetMessageVisibility(
	lifetime *flow.Lifetime,
	hc flow.EndHandlerContext[models.SqsMessage],
	msgs []*flow.Message[models.SqsMessage]) []*flow.EndHandlerResult {

	logger := hc.Logger

	// Build a map of SQS message IDs to message objects for lookup later
	msgMap := make(map[string]*flow.Message[models.SqsMessage])
	for _, v := range msgs {
		msgMap[*v.Value().Msg.MessageId] = v
	}

	requests := make([]models.SqsMessage, 0, len(msgs))
	for _, v := range msgs {
		request := v.Value()
		requests = append(requests, request)
	}
	res, err := c.setVisibility(lifetime, requests, 0)
	if err != nil {
		logger.Warn("Error returned when calling ChangeMessageVisibilityBatch to reset visibility", "ErrorMessage", err.Error())
		return hc.Errors(msgs, err)
	}

	// Build the handler result for the ones which failed
	results := make([]*flow.EndHandlerResult, 0, len(res.Failed))
	for _, v := range res.Failed {
		inputMsg := msgMap[*v.Id]
		err := errors.New(*v.Message)
		result := hc.Error(inputMsg, err)
		results = append(results, result)
	}

	return results
}

// ResetGroupVisibility is the handler that received a collection of messages from the same group,
// and performs a best effort attempt at setting their visibility to 0. Failures are ignored.
// Passes on empty messages to the receive flow for receiving new messages.
func (c *SqsClient) ResetGroupVisibility(
	lifetime *flow.Lifetime,
	hc flow.HandlerContext[[]models.SqsMessage, struct{}],
	msg *flow.Message[[]models.SqsMessage]) *flow.HandlerResult[struct{}] {

	logger := hc.Logger

	groupMsgs := msg.Value()
	requests := make([]models.SqsMessage, 0, len(groupMsgs))
	for _, v := range groupMsgs {
		request := v
		requests = append(requests, request)
	}

	chunks := slices.Chunk(requests, 10)
	for v := range chunks {
		_, err := c.setVisibility(lifetime, v, 0)
		if err != nil && (lifetime.IsStopping() || lifetime.IsStopped()) {
			// Context cancelled, return the error
			return hc.Error(msg, err)
		} else if err != nil {
			logger.Warn("Error returned when calling ChangeMessageVisibilityBatch to reset group visibility", "ErrorMessage", err.Error())
		}
	}

	nextMsgs := make([]struct{}, len(groupMsgs))
	return hc.Success(msg, nextMsgs...)
}

func (c *SqsClient) setVisibility(
	lifetime *flow.Lifetime,
	msgs []models.SqsMessage,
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

	res, err := c.client.ChangeMessageVisibilityBatch(lifetime.StoppedContext, &req)
	return res, err
}
