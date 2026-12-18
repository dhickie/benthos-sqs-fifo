package flow

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/util"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

const (
	logPropPipeName   = "pipeName"
	logPropNumMsgs    = "numMsgs"
	logPropNumBatches = "numBatches"

	defaultBatchSize          = 1
	defaultBatchPeriodSeconds = 3600
)

// This is a threadsafe FIFO transport for sending messages between handlers.
// Batching is applied by the pipe according to the batch policy prior to sending it to the handler
// on the other end of the output.
type pipe struct {
	id   string // A unique identifier for the pipe
	name string // A name for the pipe - used in logging

	lifetime *Lifetime // Lifetime of the application - tells the processing loops when to stop

	bp   *batchPolicy  // The batch policy that governs when batches are propagated to receivers
	size *atomic.Int32 // The number of messages waiting to be received in the pipe

	input  chan []any       // The input channel for incoming messages
	output chan *handlerJob // The output channel for outgoing jobs

	flowName  string   // The name of the flow that the outgoing handler is part of
	nextFlows []string // The names of the possible flows to which the outgoing handler can send messages

	ticker *time.Ticker // The ticker that governs the pushing of batches according to the batch policy

	messages []*message   // Collection of pending un-batched messages
	batches  [][]*message // Pending batches that haven't yet been received

	batchLock *sync.Mutex       // The lock for providing thread safe access to the batch collection
	batchCond *util.ContextCond // Used for signalling a receiver thread that a new batch is available
	closeLock *sync.Mutex       // Ensures that a single call to Close is processed at a time, providing safe closure
	wg        *sync.WaitGroup   // Used to signal the app that all the loops have stopped when stopping the app

	logger *slog.Logger
}

// Creates a pipe with the provided name, using the provided batch policy and logger.
// flowName is the name of the flow that the handler on the other end of the output is part of,
// while nextFlows is the name of the flows that follow on from that handler.
func newPipe(lifetime *Lifetime, wg *sync.WaitGroup, name string, bp *batchPolicy, logger *slog.Logger, flowName string, nextFlows []string) *pipe {
	// Apply a default batch policy if one isn't provided
	if bp == nil {
		bp = newBatchPolicy(defaultBatchSize, time.Duration(defaultBatchPeriodSeconds)*time.Second)
	}
	if logger == nil {
		logger = slog.Default()
	}

	bLock := &sync.Mutex{}
	c := &pipe{
		id:        uuid.NewString(),
		name:      name,
		lifetime:  lifetime,
		bp:        bp,
		input:     make(chan []any),
		output:    make(chan *handlerJob),
		flowName:  flowName,
		nextFlows: nextFlows,
		messages:  make([]*message, 0),
		ticker:    time.NewTicker(bp.period),
		batches:   make([][]*message, 0),
		batchLock: bLock,
		batchCond: util.NewContextCond(bLock),
		closeLock: &sync.Mutex{},
		wg:        wg,
		size:      new(atomic.Int32),
		logger:    logger,
	}
	c.wg.Go(c.inputLoop)
	c.wg.Go(c.outputLoop)
	return c
}

// Sends the provided message(s) to the pipe.
func (c *pipe) send(ctx context.Context, m ...any) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.input <- m:
		return nil
	}
}

// Receives the next batch of messages from the pipe, blocking until one is available, in the form
// of a handlerJob.
// Returns an error if the lifetime context is cancelled while waiting for messages to be available.
// If the provided context is cancelled, any wait for a new batch is abandoned and an error is returned.
func (c *pipe) receive(ctx context.Context) (*handlerJob, error) {
	select {
	case <-c.lifetime.Stopped():
		c.logger.Debug("Pipe closed while waiting for batch", logPropPipeName, c.name)
		return nil, c.lifetime.StoppedContext.Err()
	case <-ctx.Done():
		c.logger.Debug("Context cancelled while waiting for batch", logPropPipeName, c.name)
		return nil, ctx.Err()
	case m := <-c.output:
		return m, nil
	}
}

// Returns the output channel for the pipe.
func (c *pipe) receiveChan() <-chan *handlerJob {
	return c.output
}

// Loop that manages the batching and propagation of incoming messages according to the pipe's batch policy.
func (c *pipe) inputLoop() {
	for {
		select {
		case <-c.lifetime.Stopped():
			c.logger.Debug("Input loop: lifetime context cancelled - killing loop", logPropPipeName, c.name)
			return
		case <-c.ticker.C: // Batch period has expired
			c.logger.Debug("Input loop: batch period expired", logPropPipeName, c.name)
			c.propagateBatch(true)
		case m := <-c.input: // Messages received on the input channel
			c.logger.Debug("Input loop: received new messages", logPropPipeName, c.name, logPropNumMsgs, len(m))
			c.size.Add(int32(len(m)))

			msgs := make([]*message, len(m))
			for i, v := range m {
				msgs[i] = &message{
					id:    uuid.NewString(),
					value: v,
				}
			}
			c.messages = append(c.messages, msgs...)

			if len(c.messages) >= c.bp.number {
				c.ticker.Reset(c.bp.period)
				c.propagateBatch(false)
			}
		}
	}
}

// Batches pending messages and makes them available for receipt.
// If batchAll is true, all pending messages will be batched regardless of whether they fill full batches.
// If batchAll is false, messages are only batched if they can fill a full batch.
func (c *pipe) propagateBatch(batchAll bool) {
	c.batchLock.Lock()
	defer c.batchLock.Unlock()

	batches := slices.Chunk(c.messages, c.bp.number)
	for v := range batches {
		if len(v) == c.bp.number || (len(v) > 0 && batchAll) {
			if len(c.batches) == 0 {
				c.batchCond.Signal()
			}
			c.logger.Debug("Input loop: batch propagated", logPropPipeName, c.name, logPropNumMsgs, len(v))
			c.batches = append(c.batches, v)
			c.messages = c.messages[len(v):]
		}
	}
}

// Loop that manages serving batches to the receiving handler.
func (c *pipe) outputLoop() {
	stopLog := func() {
		c.logger.Debug("Output loop: stopping", logPropPipeName, c.name)
	}
	nextFunc := func() (*handlerJob, error) {
		c.batchLock.Lock()
		defer c.batchLock.Unlock()

		for len(c.batches) == 0 {
			if err := c.batchCond.Wait(c.lifetime.StoppedContext); err != nil {
				c.logger.Debug("Output loop: lifetime context cancelled while waiting for batch", logPropPipeName, c.name)
				return nil, err
			}
		}

		next := c.batches[0]
		c.batches = c.batches[1:]
		job := &handlerJob{
			context: handlerContext{
				Logger:      c.logger,
				currentFlow: c.flowName,
				nextFlows:   c.nextFlows,
			},
			msgs: next,
		}
		return job, nil
	}

	for {
		nextBatch, err := nextFunc()
		if err != nil {
			stopLog()
			return
		}

		select {
		case <-c.lifetime.Stopped(): // App has stopped
			c.logger.Debug("Output loop: lifetime context cancelled while waiting for receiver", logPropPipeName, c.name)
			stopLog()
			return
		case c.output <- nextBatch:
			c.logger.Debug("Output loop: batch received", logPropPipeName, c.name, logPropNumMsgs, len(nextBatch.msgs))
			c.size.Add(int32(len(nextBatch.msgs) * -1))
		}
	}
}
