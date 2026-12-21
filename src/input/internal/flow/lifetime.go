package flow

import (
	"context"
	"sync"
)

// Lifetime provides access to the current lifetime state of the application. It has two Context
// objects - one which will be cancelled when the application has started shutting down, and one
// which is cancelled when the application has stopped and no further work should be completed.
type Lifetime struct {
	StoppingContext context.Context // StoppingContext is cancelled when the application has begun stopping
	StoppedContext  context.Context // StoppedContext is cancelled when the application has stopped

	stoppingCancel context.CancelFunc
	stoppedCancel  context.CancelFunc

	stopLock   sync.RWMutex
	isStopping bool
	isStopped  bool
}

func newLifetime(parent context.Context) *Lifetime {
	stopping, stoppingCancel := context.WithCancel(parent)
	stopped, stoppedCancel := context.WithCancel(parent)

	return &Lifetime{
		StoppingContext: stopping,
		stoppingCancel:  stoppingCancel,
		StoppedContext:  stopped,
		stoppedCancel:   stoppedCancel,
		stopLock:        sync.RWMutex{},
		isStopping:      false,
		isStopped:       false,
	}
}

// IsStopping returns a boolean indicating whether the application is currently stopping.
// It returns false if the application hasn't begun stopping yet, or if the application
// has already stopped.
func (l *Lifetime) IsStopping() bool {
	l.stopLock.RLock()
	defer l.stopLock.RUnlock()

	return l.isStopping
}

// IsStopped returns a boolean indicating whether the application has stopped.
func (l *Lifetime) IsStopped() bool {
	l.stopLock.RLock()
	defer l.stopLock.RUnlock()

	return l.isStopped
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
	l.stopLock.Lock()
	defer l.stopLock.Unlock()

	if !l.isStopped && !l.isStopping {
		l.stoppingCancel()
		l.isStopping = true
	}
}

func (l *Lifetime) setStopped() {
	l.stopLock.Lock()
	defer l.stopLock.Unlock()

	if !l.isStopped {
		l.stoppedCancel()
		l.isStopped = true

		if !l.isStopping {
			l.stoppingCancel()
		} else {
			l.isStopping = false
		}
	}
}
