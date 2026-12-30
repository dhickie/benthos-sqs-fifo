package components

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
)

// Tracker is responsible for keeping track of the state of all messages that currently sit in the
// buffer. It is strictly single threaded, with the exception of the GetNextMessage function, which
// is the only function made available outside of the flow framework.
type Tracker struct {
	groupsById  map[string][]*models.SqsMessage
	msgsById    map[string]*models.SqsMessage
	pendingChan chan *models.SqsMessage
	maxAttempts int
}

// NewTracker returns a new Tracker instance using the provided input configuration.
func NewTracker(conf *models.InputConfig) *Tracker {
	return &Tracker{
		groupsById:  make(map[string][]*models.SqsMessage),
		msgsById:    make(map[string]*models.SqsMessage),
		pendingChan: make(chan *models.SqsMessage, conf.MaxInFlightMessages),
		maxAttempts: conf.MaxProcessingAttempts,
	}
}

// GetNextMessage returns the next message available to be received from the input.
// This function blocks until a message is available, or returns an error if the provided context
// is cancelled.
func (t *Tracker) GetNextMessage(ctx context.Context) (*models.SqsMessage, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case msg := <-t.pendingChan:
		return msg, nil
	}
}

// AddMessage is the handler that adds a new message to the tracker.
func (t *Tracker) AddMessage(
	_ *flow.Lifetime,
	_ flow.EndHandlerContext[models.SqsMessage],
	msg *flow.Message[models.SqsMessage]) *flow.EndHandlerResult {

	sqsMessage := msg.Value()
	groupId := sqsMessage.GetGroupId()
	if group, ok := t.groupsById[groupId]; ok {
		group = append(group, &sqsMessage)
		t.groupsById[groupId] = group
		t.msgsById[*sqsMessage.Msg.MessageId] = &sqsMessage
	} else {
		group := make([]*models.SqsMessage, 1)
		group[0] = &sqsMessage
		t.groupsById[groupId] = group
		t.msgsById[*sqsMessage.Msg.MessageId] = &sqsMessage

		// Since this group is new, make the first message available to the input
		t.pendingChan <- &sqsMessage
	}

	return nil
}

// RemoveMessage is the handler that removes the provided message from the tracker, and if there
// are more messages from its group available, makes them available to send down the benthos
// pipeline.
func (t *Tracker) RemoveMessage(
	_ *flow.Lifetime,
	hc flow.HandlerContext[models.SqsMessage, struct{}],
	msg *flow.Message[models.SqsMessage]) *flow.HandlerResult[struct{}] {

	sqsMsg := msg.Value()
	groupId := sqsMsg.GetGroupId()
	msgId := *sqsMsg.Msg.MessageId

	if group, ok := t.groupsById[groupId]; ok {
		group = group[1:]
		if len(group) > 0 {
			// Make the next message available from this group if there is one
			t.pendingChan <- group[0]
			t.groupsById[groupId] = group
		} else {
			delete(t.groupsById, groupId)
		}
	}

	delete(t.msgsById, msgId)

	return hc.Success(msg, struct{}{})
}

// PurgeGroup is the handler that removes all messages for a particular group from the tracker,
// based on the incoming message's group ID.
// It passes on a collection of all purged messages.
func (t *Tracker) PurgeGroup(
	_ *flow.Lifetime,
	hc flow.HandlerContext[models.SqsMessage, []models.SqsMessage],
	msg *flow.Message[models.SqsMessage]) *flow.HandlerResult[[]models.SqsMessage] {

	sqsMsg := msg.Value()
	groupId := (&sqsMsg).GetGroupId()

	if groupMsgs, ok := t.groupsById[groupId]; ok {
		for _, v := range groupMsgs {
			delete(t.msgsById, *v.Msg.MessageId)
		}

		delete(t.groupsById, groupId)
	}

	return nil
}

// GetMessageById is the handler that passes on the message with the provided ID.
// If no message exists in the tracker with the provided ID, the request is ignored.
func (t *Tracker) GetMessageById(
	_ *flow.Lifetime,
	hc flow.HandlerContext[string, models.SqsMessage],
	msg *flow.Message[string]) *flow.HandlerResult[models.SqsMessage] {

	msgId := msg.Value()
	if sqsMsg, ok := t.msgsById[msgId]; ok {
		return hc.Success(msg, *sqsMsg)
	}

	// Unknown message ID, ignore the request
	hc.Logger.Debug("Received request to get message for unknown ID", "MessageId", msgId)
	return nil
}

// GetAllMessages is the handler that passes on all messages currently in the tracker, as a series
// of individual messages.
func (t *Tracker) GetAllMessages(
	_ *flow.Lifetime,
	hc flow.HandlerContext[struct{}, models.SqsMessage],
	msg *flow.Message[struct{}]) *flow.HandlerResult[models.SqsMessage] {

	msgs := make([]models.SqsMessage, 0, len(t.msgsById))
	for _, v := range t.msgsById {
		msgs = append(msgs, *v)
	}

	return hc.Success(msg, msgs...)
}

// AddProcessAttempt is the handler that increments the counter of how many times a message has
// attempted by be processed by the benthos pipeline. If it's hit its max attempts limit, it passes
// on the message so that the purge handler can purge the whole group from the tracker and the
// messages can have their visibilities reset.
func (t *Tracker) AddProcessAttempt(
	_ *flow.Lifetime,
	hc flow.HandlerContext[string, models.SqsMessage],
	msg *flow.Message[string]) *flow.HandlerResult[models.SqsMessage] {

	logger := hc.Logger
	msgId := msg.Value()

	if sqsMsg, ok := t.msgsById[msgId]; ok {
		sqsMsg.AttemptNo++

		if sqsMsg.AttemptNo > t.maxAttempts {
			// Limit reached, abandon all messages in this group
			logger.Debug("Message has reached maximum number of attempts - purging group",
				"MessageId", msgId,
				"GroupId", sqsMsg.GetGroupId(),
				"NextAttemptNo", sqsMsg.AttemptNo)
			return hc.Success(msg, *sqsMsg)
		} else {
			// Make the message available again
			t.pendingChan <- sqsMsg
		}
	}

	return nil
}

// SetMessageVisibility is the handler that updates the message visibility deadline a message.
// The updated message is the one that shares its ID with the one provided in the message, and the
// visibility value used is the one from the incoming message.
// If no message exists in the tracker with the ID of the provided message, the request is ignored.
func (t *Tracker) SetMessageVisibility(
	_ *flow.Lifetime,
	hc flow.EndHandlerContext[models.SqsMessage],
	msg *flow.Message[models.SqsMessage]) *flow.EndHandlerResult {

	sqsMsg := msg.Value()
	if storedMsg, ok := t.msgsById[*sqsMsg.Msg.MessageId]; ok {
		storedMsg.Deadline = sqsMsg.Deadline
	} else {
		hc.Logger.Debug("Ignored request to update message visibility for unknown ID",
			"MessageId", *sqsMsg.Msg.MessageId)
	}

	return nil
}
