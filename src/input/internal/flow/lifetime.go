package flow

import "context"

// Lifetime provides access to the current lifetime state of the application. It has two Context
// objects - one which will be cancelled when the application has started shutting down, and one
// which is cancelled when the application has stopped and no further work should be completed.
type Lifetime struct {
	StoppingContext context.Context // StoppingContext is cancelled when the application has begun stopping
	StoppedContext  context.Context // StoppedContext is cancelled when the application has stopped

	stoppingCancel context.CancelFunc
	stoppedCancel  context.CancelFunc
}

func newLifetime(parent context.Context) *Lifetime {
	stopping, stoppingCancel := context.WithCancel(parent)
	stopped, stoppedCancel := context.WithCancel(parent)

	return &Lifetime{
		StoppingContext: stopping,
		stoppingCancel:  stoppingCancel,
		StoppedContext:  stopped,
		stoppedCancel:   stoppedCancel,
	}
}

// Stopping returns a channel which is closed when the application has begun stopping.
// This is shorthand for calling Lifetime.StoppingContext.Done()
func (l *Lifetime) Stopping() <-chan struct{} {
	return l.StoppingContext.Done()
}

// Stopped returns a channel which is closed when the application has stopped.
// This is shorthand for calling Lifetime.StoppedContext.Done()
func (l *Lifetime) Stopped() <-chan struct{} {
	return l.StoppedContext.Done()
}

func (l *Lifetime) setStopping() {
	l.stoppingCancel()
}

func (l *Lifetime) setStopped() {
	l.stoppedCancel()
}
