package sqs_fifo

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/components"
	"dhickie/benthos-sqs-fifo/src/input/internal/flow"
	"dhickie/benthos-sqs-fifo/src/input/internal/interfaces"
	"dhickie/benthos-sqs-fifo/src/input/internal/logging"
	"dhickie/benthos-sqs-fifo/src/input/internal/models"
	"dhickie/benthos-sqs-fifo/src/input/internal/util"
	"errors"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	metaKeyMsgId         = "sqs_message_id"
	metaKeyReceiptHandle = "sqs_receipt_handle"
	metaKeyReceiveCount  = "sqs_approximate_receive_count"
	metaKeyGroupId       = "sqs_message_group_id"

	attKeyReceiveCount = "ApproximateReceiveCount"
	attKeyGroupId      = "MessageGroupId"

	maxSqsBatchSize = 10
)

// SqsFifoInput is the top level object that interacts with the Connect SDK.
type SqsFifoInput struct {
	conf *models.InputConfig // The configuration for the input

	tracker   *components.Tracker   // Tracks the state of any messages pulled by the input
	sqsClient *components.SqsClient // Manages interaction with SQS
	refresher *components.Refresher // Manages refreshing message deadlines at an appropriate time

	receiveTrigger *flow.ManualTrigger[struct{}]
	ackTrigger     *flow.ManualTrigger[string]
	nackTrigger    *flow.ManualTrigger[string]
	refreshTrigger *flow.TimerTrigger[struct{}]

	appBuilder *flow.AppBuilder
	app        *flow.BuiltApp

	logger *service.Logger
}

// NewSqsFifoInput returns a new input object, ready for connecting to SQS
func NewSqsFifoInput(sqsClient interfaces.ISqsClient, conf *models.InputConfig, logger *service.Logger) *SqsFifoInput {
	maxAckBatchSize := util.BoundInt(conf.MaxPendingAcks, 1, maxSqsBatchSize)
	maxReceiveBatchSize := util.BoundInt(conf.MaxInFlightMessages, 1, maxSqsBatchSize)

	// Build our component implementations
	tracker := components.NewTracker(conf)
	client := components.NewSqsClient(sqsClient, conf)
	refresher := components.NewRefresher(conf.VisibilityTimeoutSeconds)

	// Build the triggers
	receiveTrigger := flow.NewManualTrigger[struct{}]()
	ackTrigger := flow.NewManualTrigger[string]()
	nackTrigger := flow.NewManualTrigger[string]()
	refreshTrigger := flow.NewTimerTrigger(time.Second, struct{}{})

	// Define the flows
	// TODO - configure logger
	receiveMsgsFlow := flow.Flow[struct{}]("receiveMessages").
		WithHandler(
			flow.Handler[struct{}, models.SqsMessage]("sqsReceiveMessages").
				WithBatching(maxReceiveBatchSize, time.Second).
				WithRetryPeriod(time.Duration(0)). // We use long polling so retry immediately
				WithHandleFunc(client.ReceiveMessages),
		).
		WithHandler(
			flow.EndHandler[models.SqsMessage]("trackerAddMessage").
				WithHandleFunc(tracker.AddMessage),
		).
		WithTrigger(receiveTrigger)
	purgeGroupFlow := flow.Flow[models.SqsMessage]("purgeGroup").
		WithHandler(
			flow.Handler[models.SqsMessage, []models.SqsMessage]("trackerPurgeGroup").
				WithHandleFunc(tracker.PurgeGroup),
		).
		WithHandler(
			flow.Handler[[]models.SqsMessage, struct{}]("sqsResetGroupVisibility").
				WithHandleFunc(client.ResetGroupVisibility),
		).
		WithFlow(receiveMsgsFlow)
	ackFlow := flow.Flow[string]("ack").
		WithHandler(
			flow.Handler[string, models.SqsMessage]("getMessageById").
				WithHandleFunc(tracker.GetMessageById),
		).
		WithHandler(
			flow.Handler[models.SqsMessage, models.SqsMessage]("sqsDeleteMessage").
				WithBatching(maxAckBatchSize, time.Second).
				WithMaxAttempts(3).
				WithErrorFlow(purgeGroupFlow).
				WithHandleFunc(client.DeleteMessages),
		).
		WithHandler(
			flow.Handler[models.SqsMessage, struct{}]("ackTrackerRemoveMessage").
				WithHandleFunc(tracker.RemoveMessage),
		).
		WithFlow(receiveMsgsFlow).
		WithTrigger(ackTrigger)
	nackFlow := flow.Flow[string]("nack").
		WithHandler(
			flow.Handler[string, models.SqsMessage]("trackerAddAttempt").
				WithHandleFunc(tracker.AddProcessAttempt),
		).
		WithFlow(purgeGroupFlow).
		WithTrigger(nackTrigger)
	refreshFlow := flow.Flow[struct{}]("refreshDeadlines").
		WithHandler(
			flow.Handler[struct{}, models.SqsMessage]("refreshTrackerGetAllMessages").
				WithHandleFunc(tracker.GetAllMessages),
		).
		WithHandler(
			flow.Handler[models.SqsMessage, models.SqsMessage]("refresherCheckDeadline").
				WithHandleFunc(refresher.CheckDeadline),
		).
		WithHandler(
			flow.Handler[models.SqsMessage, models.SqsMessage]("refreshSqsSetVisibility").
				WithBatching(maxSqsBatchSize, time.Second).
				WithMaxAttempts(3).
				WithErrorFlow(purgeGroupFlow).
				WithHandleFunc(client.SetMessageVisibility),
		).
		WithHandler(
			flow.EndHandler[models.SqsMessage]("trackerSetVisibility").
				WithHandleFunc(tracker.SetMessageVisibility),
		).
		WithTrigger(refreshTrigger)
	stopFlow := flow.Flow[struct{}]("resetVisibilityTimeouts").
		WithHandler(
			flow.Handler[struct{}, models.SqsMessage]("stopTrackerGetAllMessages").
				WithHandleFunc(tracker.GetAllMessages),
		).
		WithHandler(
			flow.EndHandler[models.SqsMessage]("sqsResetVisibility").
				WithMaxAttempts(1).
				WithBatching(maxSqsBatchSize, time.Duration(100)*time.Millisecond).
				WithHandleFunc(client.ResetMessageVisibility),
		)

	// Define components
	maxReceiverConcurrency := (conf.MaxInFlightMessages / maxReceiveBatchSize) + 1
	maxAckConcurrency := (conf.MaxInFlightMessages / maxAckBatchSize) + 1

	// Receiving has its own component to prevent long polling from clogging up the worker pool
	sqsReceiverComponent := flow.Component("sqsReceiver").
		WithConcurrency(maxReceiverConcurrency).
		WithHandlers("sqsReceiveMessages")
	sqsComponent := flow.Component("sqsClient").
		WithConcurrency(maxAckConcurrency).
		WithHandlers(
			"sqsDeleteMessage",
			"refreshSqsSetVisibility",
			"sqsResetVisibility",
			"sqsResetGroupVisibility",
		)
	refresherComponent := flow.Component("refresher").
		WithConcurrency(conf.MaxInFlightMessages).
		WithHandlers(
			"refresherCheckDeadline",
		)
	trackerComponent := flow.Component("tracker").
		WithConcurrency(1).
		WithHandlers(
			"trackerAddMessage",
			"getMessageById",
			"ackTrackerRemoveMessage",
			"trackerAddAttempt",
			"refreshTrackerGetAllMessages",
			"trackerSetVisibility",
			"stopTrackerGetAllMessages",
			"trackerPurgeGroup",
		)

	// Define the app
	app := flow.App(context.Background(), "sqs-fifo-input").
		WithFlow(ackFlow).
		WithFlow(nackFlow).
		WithFlow(refreshFlow).
		WithStopFlow(struct{}{}, stopFlow).
		WithComponents(sqsReceiverComponent, sqsComponent, refresherComponent, trackerComponent).
		WithLogger(logging.NewBenthosSlogger(logger))

	return &SqsFifoInput{
		conf: conf,

		tracker:   tracker,
		refresher: refresher,
		sqsClient: client,

		receiveTrigger: receiveTrigger,
		ackTrigger:     ackTrigger,
		nackTrigger:    nackTrigger,
		refreshTrigger: refreshTrigger,

		appBuilder: app,

		logger: logger,
	}
}

// ConnectionTest tests that the input can reach the target queue successfully by running a health check
func (i *SqsFifoInput) ConnectionTest(ctx context.Context) service.ConnectionTestResults {
	tOut, err := i.sqsClient.GetQueueVisibilityTimeout(ctx)
	if err != nil {
		return service.ConnectionTestFailed(err).AsList()
	}

	// Set the visibility timeout for use later
	i.conf.VisibilityTimeoutSeconds = tOut

	return service.ConnectionTestSucceeded().AsList()
}

// Connect starts the input by building the app and seeding the initial requests for messages
func (i *SqsFifoInput) Connect(ctx context.Context) error {
	// Get the visibility timeout for the queue if we haven't got it already
	if i.conf.VisibilityTimeoutSeconds == 0 {
		tOut, err := i.sqsClient.GetQueueVisibilityTimeout(ctx)
		if err != nil {
			return err
		}

		i.conf.VisibilityTimeoutSeconds = tOut
	}

	if app, err := i.appBuilder.Build(); err != nil {
		return err
	} else {
		i.app = app
	}

	i.logger.Debug("Input flows built")

	triggers := make([]struct{}, i.conf.MaxInFlightMessages)
	i.receiveTrigger.Trigger(ctx, triggers...)
	i.logger.Debug("Initial receive requests seeded")

	return nil
}

// Read gets the next message to be processed by the pipeline, and a callback function to call once it has been
// fully processed
func (i *SqsFifoInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	sqsMsg, err := i.tracker.GetNextMessage(ctx)
	if err != nil {
		return nil, nil, err
	}

	i.logger.Debugf("Retrieved message ID %v from input", *sqsMsg.Msg.MessageId)

	sMsg := service.NewMessage([]byte(*sqsMsg.Msg.Body))
	addSQSMetadata(sMsg, sqsMsg)

	msgId := *sqsMsg.Msg.MessageId
	ackFunc := func(pCtx context.Context, err error) error {
		if err != nil {
			i.nackTrigger.Trigger(pCtx, msgId)
		} else {
			i.ackTrigger.Trigger(pCtx, msgId)
		}

		return nil
	}

	return sMsg, ackFunc, nil
}

// Close closes the connection to the SQS queue, shutting down gracefully if possible
func (i *SqsFifoInput) Close(ctx context.Context) error {
	if graceful := i.app.Stop(ctx); !graceful {
		return errors.New("Input was force stopped before in progress flows could complete")
	}

	return nil
}

// Adds SQS metadata to the outgoing Connect message for later parts of the pipeline
func addSQSMetadata(sMsg *service.Message, sqsMsg *models.SqsMessage) {
	sMsg.MetaSetMut(metaKeyMsgId, *sqsMsg.Msg.MessageId)
	sMsg.MetaSetMut(metaKeyReceiptHandle, *sqsMsg.Msg.ReceiptHandle)

	addAttributeMetadataIfNotNil(sMsg, metaKeyReceiveCount, attKeyReceiveCount, sqsMsg.Msg.Attributes)
	addAttributeMetadataIfNotNil(sMsg, metaKeyGroupId, attKeyGroupId, sqsMsg.Msg.Attributes)

	for k, v := range sqsMsg.Msg.MessageAttributes {
		if v.StringValue != nil {
			sMsg.MetaSetMut(k, *v.StringValue)
		}
	}
}

// Adds an SQS attribute (not to be confused with message attributes) to the connect message if it exists
func addAttributeMetadataIfNotNil(msg *service.Message, mKey string, aKey string, attributes map[string]string) {
	if v, ok := attributes[aKey]; ok {
		msg.MetaSetMut(mKey, v)
	}
}
