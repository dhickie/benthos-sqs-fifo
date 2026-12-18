package flow

import (
	"dhickie/benthos-sqs-fifo/src/input/internal/test/wait"
	"dhickie/benthos-sqs-fifo/src/input/internal/util"
	"fmt"
	"log/slog"
	"sync"
)

// Represents a pool of worker goroutines which pick up work when it becomes available
type workerPool struct {
	workers  []*worker
	workChan chan *workItem

	lifetime *Lifetime
	wg       *sync.WaitGroup        // Tracks work currently in progress by this worker pool
	appWg    *util.ContextWaitGroup // Tracks number of messages in progress across whole app
	stopped  chan struct{}

	logger *slog.Logger
}

// Creates a new worker pool.
// Concurrency of the pool is controlled by the number of workers provided when creating the pool.
func newWorkerPool(lifetime *Lifetime, wg *sync.WaitGroup, logger *slog.Logger, appWg *util.ContextWaitGroup, numWorkers int) *workerPool {
	workers := make([]*worker, numWorkers)
	input := make(chan *workItem)
	for i := range numWorkers {
		workers[i] = newWorker(lifetime, wg, input)
	}

	wp := &workerPool{
		workers:  workers,
		workChan: input,
		lifetime: lifetime,
		wg:       wg,
		appWg:    appWg,
		stopped:  make(chan struct{}),
		logger:   logger,
	}

	return wp
}

// Tasks the worker pool with executing the provided handler job using the provided handler.
// This call blocks until the job has been picked up by a worker in the pool.
// When the work is executed, it also applies the retry policy.
// The worker won't pick up new work until the work is completed successfully or abandoned.
func (p *workerPool) do(h *handler, job *handlerJob, o map[string]*pipe, retryPolicy *retryPolicy) error {
	f := func() error {
		defer p.appWg.Add(len(job.msgs) * -1) // Reduce the counter of in-progress messages across the whole app

		numAttempts := 0

		// Try until we succeed or hit the maximum number of attempts
		for {
			numAttempts++

			hCtx := job.context
			r := h.handle(p.lifetime, hCtx, job.msgs)
			errors := make([]*handlerResult, 0, len(job.msgs))

			// Work through the results, sending successes on to subsequent handlers as appropriate
			for _, v := range r {
				if v.err == nil {
					// Send the results to the correct pipes for that flow (in the case of split handlers)
					p.appWg.Add(len(v.results))
					for _, w := range v.results {
						if pipe, ok := o[w.flowName]; !ok {
							p.logger.Error(
								"Split handler attempted to trigger non-existqnt flow",
								"handlerName",
								h.name,
								"requestedFlow",
								w.flowName)
						} else {
							pipe.send(p.lifetime.StoppedContext, w.value)
						}
					}
				} else if p.lifetime.StoppedContext.Err() != nil { // Was the context cancelled?
					return p.lifetime.StoppedContext.Err()
				} else {
					errors = append(errors, v)
				}
			}

			if len(errors) == 0 {
				return nil
			}

			if retryPolicy != nil {
				msgMap := make(map[string]*message)
				for _, v := range job.msgs {
					msgMap[v.id] = v
				}

				errorMsgs := make([]*message, len(errors))
				for i, v := range errors {
					errorMsgs[i] = msgMap[v.id]
				}

				if retryPolicy.maxAttempts == 0 || numAttempts < retryPolicy.maxAttempts {
					// Retry the failures
					job.msgs = errorMsgs

					if err := wait.For(p.lifetime.StoppedContext, retryPolicy.interval); err != nil {
						return err // Return the error from the context if it was cancelled while waiting
					}
					continue
				} else if retryPolicy.errPipe != nil {
					// Send the messages to the error pipe
					errorMsgValues := make([]any, len(errorMsgs))
					for i, v := range errorMsgs {
						errorMsgValues[i] = v.value
					}
					if err := retryPolicy.errPipe.send(p.lifetime.StoppedContext, errorMsgValues...); err != nil {
						return err
					}
					p.appWg.Add(len(job.msgs))
				} else {
					msgIds := ""
					for _, v := range job.msgs {
						msgIds += fmt.Sprintf(", %v", v.id)
					}

					p.logger.Error(
						"Message handling failed - abandoning message",
						"messageIds", msgIds,
						"numAttempts", numAttempts)
				}
			}

			return nil
		}
	}
	wi := newWorkItem(f)

	select {
	case <-p.lifetime.Stopped():
		return p.lifetime.StoppedContext.Err()
	case p.workChan <- wi:
		return nil
	}
}

// A worker that makes up part of the pool and picks up work to execute
type worker struct {
	input    chan *workItem
	lifetime *Lifetime
}

// Creates a new worker.
// The provided Context is cancelled when the worker should stop.
// The provided WaitGroup is used to signal when the worker has stopped.
func newWorker(lifetime *Lifetime, wg *sync.WaitGroup, input chan *workItem) *worker {
	w := &worker{
		input:    input,
		lifetime: lifetime,
	}

	wg.Go(w.run)
	return w
}

// Processing loop for the worker executing work.
func (w *worker) run() {
	var i *workItem
	var err error

	for {
		select {
		case <-w.lifetime.Stopped():
			return
		default:
		}

		select {
		case <-w.lifetime.Stopped():
			return
		case i = <-w.input:
			if err = i.f(); err != nil {
				// The work function only returns an error if the context is cancelled
				return
			}
		}
	}
}

// Represents a unit of work to be executed.
type workItem struct {
	f func() error // The function to execute to do the work
}

// Creates a new work item using the provided work function.
// The provided ContextWaitGroup is referenced by components to wait for in-progress work to
// finish before stopping the component during shutdown.
func newWorkItem(f func() error) *workItem {
	return &workItem{
		f: f,
	}
}
