package flow

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/util"
	"log/slog"
	"sync"
	"time"
)

// Represents a grouping of handlers into a component that shares a concurrency pool
type component struct {
	inputMap  map[string]*handler              // Map of input pipe IDs to handlers
	outputMap map[string]map[string]*pipe      // Map of handler IDs to output pipes
	retryMap  map[string]*retryPolicy          // Map of handler IDs to their retry policies
	inputs    []*pipe                          // All the input pipes
	rChan     []*<-chan *handlerJob            // All of the receive channels for incoming pipes
	rChanMap  map[*<-chan *handlerJob]*handler // Map of receive channels to their corresponding handlers

	ctx context.Context // Lifetime context
	wg  *sync.WaitGroup // App waitgroup that tracks how many goroutines are running

	workerPool *workerPool
	workWgMap  map[*handler]*util.ContextWaitGroup // For keeping track of work currently being carried out by the worker pool

	logger *slog.Logger
}

// Dictates how failures from handlers are retried by the pipeline
type retryPolicy struct {
	errPipe     *pipe
	maxAttempts int           // 0 means retry indefinitely.
	interval    time.Duration // How long to wait between attempts
}

func newRetryPolicy(errPipe *pipe, maxAttempts int, interval time.Duration) *retryPolicy {
	return &retryPolicy{
		errPipe:     errPipe,
		maxAttempts: maxAttempts,
		interval:    interval,
	}
}

// Represents a coupling of input pipe, handler and output pipes, as well as the retry policy that's
// applied to any messages going through those entities.
type handlerCoupling struct {
	handler     *handler
	inputPipe   *pipe
	outputPipes map[string]*pipe
	retryPolicy *retryPolicy
}

func newHandlerCoupling(h *handler, in *pipe, out map[string]*pipe, retryPolicy *retryPolicy) *handlerCoupling {
	return &handlerCoupling{
		handler:     h,
		inputPipe:   in,
		outputPipes: out,
		retryPolicy: retryPolicy,
	}
}

// Represents a piece of work that needs to be carried out by a handler
type handlerJob struct {
	context handlerContext
	msgs    []*message
}

func newComponent(ctx context.Context, wg *sync.WaitGroup, logger *slog.Logger, appWg *util.ContextWaitGroup, couplings []*handlerCoupling, maxConcurrency int) *component {
	inputs := make([]*pipe, 0, len(couplings))
	inputMap := make(map[string]*handler, len(couplings))
	outputMap := make(map[string]map[string]*pipe, len(couplings))
	retryMap := make(map[string]*retryPolicy)
	rChan := make([]*<-chan *handlerJob, len(couplings))
	rChanMap := make(map[*<-chan *handlerJob]*handler, len(couplings))
	workWgMap := make(map[*handler]*util.ContextWaitGroup, maxConcurrency)

	pool := newWorkerPool(ctx, wg, logger, appWg, maxConcurrency)

	for i, c := range couplings {
		inputs = append(inputs, c.inputPipe)
		inputMap[c.inputPipe.id] = c.handler
		outputMap[c.handler.id] = c.outputPipes
		ch := c.inputPipe.receiveChan()
		rChan[i] = &ch
		rChanMap[&ch] = c.handler
		workWgMap[c.handler] = util.NewContextWaitGroup()
		retryMap[c.handler.id] = c.retryPolicy
	}

	c := &component{
		inputMap:   inputMap,
		outputMap:  outputMap,
		inputs:     inputs,
		rChan:      rChan,
		rChanMap:   rChanMap,
		ctx:        ctx,
		wg:         wg,
		workerPool: pool,
		workWgMap:  workWgMap,
		retryMap:   retryMap,
		logger:     logger,
	}

	c.wg.Go(c.processLoop)
	return c
}

// Processes incoming messages for any handler in the component
func (c *component) processLoop() {
	var i int
	var err error
	var job *handlerJob
	var ok bool
	var h *handler
	var out map[string]*pipe
	var retryPolicy *retryPolicy
	var wg *util.ContextWaitGroup

	for {
		if i, err = arraySelect(c.ctx, c.rChan, &job, &ok); err != nil {
			return
		}

		h = c.rChanMap[c.rChan[i]]
		out = c.outputMap[h.id]
		wg = c.workWgMap[h]
		retryPolicy = c.retryMap[h.id]

		// Message(s) received - schedule the work
		if err = c.workerPool.do(wg, h, job, out, retryPolicy); err != nil {
			// Context cancelled - kill the loop
			return
		}
	}
}
