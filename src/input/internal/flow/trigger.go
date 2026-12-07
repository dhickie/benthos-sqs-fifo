package flow

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Trigger describes how code can hook into flows and trigger them with data.
type Trigger[T any] interface {
	// Start should start the trigger goroutine and return, abandoning if the context is cancelled during startup.
	// Use the provided BuildFlow object for triggering the flow in question.
	Start(context.Context, *BuiltFlow[T], *slog.Logger) error
	// Stop should attempt to stop the trigger gracefully, and force stop the trigger if the context is cancelled.
	// Stop should return an error if the context is cancelled while waiting for the trigger to stop.
	Stop(context.Context) error
}

// TimerTrigger is a built in trigger which triggers a flow with the same value at a regular interval.
type TimerTrigger[T any] struct {
	flow   *BuiltFlow[T]   // The flow that's triggered
	ticker *time.Ticker    // Ticker that runs the trigger on an interval
	value  T               // The value that's sent to the flow
	wg     sync.WaitGroup  // Used to know when the trigger has stopped successfully
	ctx    context.Context // Used to cancel any pending triggers when stopping the trigger
	cancel context.CancelFunc
	logger *slog.Logger
}

// NewTimerTrigger returns a new TimerTrigger instance using the provided trigger interval and trigger value.
// T is the type of data sent to the underlying flow.
func NewTimerTrigger[T any](interval time.Duration, value T) *TimerTrigger[T] {
	ctx, cancel := context.WithCancel(context.Background())
	return &TimerTrigger[T]{
		value:  value,
		ticker: time.NewTicker(interval),
		wg:     sync.WaitGroup{},
		ctx:    ctx,
		cancel: cancel,
	}
}

// Start starts the timer trigger and starts sending the trigger value on the configured interval.
func (t *TimerTrigger[T]) Start(_ context.Context, flow *BuiltFlow[T], logger *slog.Logger) error {
	t.flow = flow
	t.logger = logger
	t.wg.Go(t.loop)
	return nil
}

// Stop stops the timer trigger and waits for the trigger loop to finish.
func (t *TimerTrigger[T]) Stop(_ context.Context) error {
	t.cancel()
	t.wg.Wait()
	return nil
}

func (t *TimerTrigger[T]) loop() {
	for {
		select {
		case <-t.ticker.C:
			if err := t.flow.Trigger(t.ctx, t.value); err != nil {
				t.logger.Info(
					"Timer trigger stopped while trying to trigger flow",
					"flowName",
					t.flow.flow.name)
				return
			}
		case <-t.ctx.Done():
			t.logger.Info(
				"Timer trigger loop stopped",
				"flowName",
				t.flow.flow.name)
			return
		}
	}
}

// ManualTrigger is a built in trigger for manually triggering a flow from external code.
// T is the type of data sent to the underlying flow.
type ManualTrigger[T any] struct {
	flow      *BuiltFlow[T]
	logger    *slog.Logger
	started   bool
	startLock *sync.RWMutex
}

// NewManaulTrigger returns a ManualTrigger instance for manually triggering a flow using the
// Trigger method.
// T is the type of data sent to the underlying flow.
func NewManualTrigger[T any]() *ManualTrigger[T] {
	return &ManualTrigger[T]{
		started:   false,
		startLock: &sync.RWMutex{},
	}
}

// Start starts the manual trigger, allowing it to be used.
// Attempts to trigger before this is called will return an error.
func (t *ManualTrigger[T]) Start(_ context.Context, flow *BuiltFlow[T], logger *slog.Logger) error {
	t.startLock.Lock()
	defer t.startLock.Unlock()

	t.flow = flow
	t.logger = logger
	t.started = true
	return nil
}

// Stop stops the manual trigger, preventing any further triggers from occuring.
func (t *ManualTrigger[T]) Stop(_ context.Context) error {
	t.startLock.Lock()
	defer t.startLock.Unlock()

	t.started = false
	return nil
}

// Trigger sends the provided data to the underlying flow.
// This method returns an error if the trigger isn't currently running.
func (t *ManualTrigger[T]) Trigger(ctx context.Context, data ...T) error {
	t.startLock.RLock()
	defer t.startLock.RUnlock()

	if !t.started {
		return errors.New("Cannot trigger a flow if the trigger hasn't been started")
	}

	return t.flow.Trigger(ctx, data...)
}
