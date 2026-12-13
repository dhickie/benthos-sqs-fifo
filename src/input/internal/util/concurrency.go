package util

import (
	"context"
	"sync"
	"sync/atomic"
)

// ContextCond provides the ability to wait until a signal is received or a context is cancelled
type ContextCond struct {
	ch chan struct{} // Channel used to signal that something has changed
	l  sync.Locker   // The locker that underlies the signal
}

// NewContextCond returns a new instance using the provided underlying locker
func NewContextCond(l sync.Locker) *ContextCond {
	return &ContextCond{
		ch: make(chan struct{}, 1),
		l:  l,
	}
}

// Wait waits until either a signal is provided to the cond or the provided context is cancelled.
// The thread calling Wait must currently hold the underlying lock before calling this method.
// Returns the error from the context if the context is cancelled.
func (c *ContextCond) Wait(ctx context.Context) error {
	c.l.Unlock()

	// Immediately exit if ctx is already cancelled
	select {
	case <-ctx.Done():
		c.l.Lock()
		return ctx.Err()
	default:
	}

	select {
	case <-ctx.Done():
		c.l.Lock()
		return ctx.Err()
	case <-c.ch:
		c.l.Lock()
		return nil
	}
}

// Wait2 waits until either a signal is provided to the cond or either provided context is cancelled.
// The thread calling Wait must currently hold the underlying lock before calling this method.
// If the first context is cancelled, its error is returned as the first error. If the second context is cancelled,
// its error is returned as the second error.
func (c *ContextCond) Wait2(ctx1, ctx2 context.Context) (error, error) {
	c.l.Unlock()

	// Immediately exist if either of the contexts are already cancelled
	select {
	case <-ctx1.Done():
		c.l.Lock()
		return ctx1.Err(), nil
	case <-ctx2.Done():
		c.l.Lock()
		return nil, ctx2.Err()
	default:
	}

	select {
	case <-ctx1.Done():
		c.l.Lock()
		return ctx1.Err(), nil
	case <-ctx2.Done():
		c.l.Lock()
		return nil, ctx2.Err()
	case <-c.ch:
		c.l.Lock()
		return nil, nil
	}
}

// Signal signals a waiting thread, if there is one, that is waiting on this condition
func (c *ContextCond) Signal() {
	select {
	case c.ch <- struct{}{}:
		return
	default:
	}
}

// Broadcast signals all waiting threads that are waiting on this condition
// When calling this method, it is highly recommended to hold the underlying lock before calling, otherwise the call
// could theoretically never return.
func (c *ContextCond) Broadcast() {
	for {
		select {
		case c.ch <- struct{}{}:
		default:
			return
		}
	}
}

// ------------------------------------------------------------------------------------------------------------------ //

// AsyncCond allows code to signal another single goroutine that it is OK to continue.
// The routines don't need to share a lock, and the signal and wait can happen asynchronously - if the signaller
// signals before a goroutine is waiting, then the next goroutine to get there won't need to wait at all.
// If the signaller signals when there is already a signal there, the signal is skipped.
type AsyncCond struct {
	ch chan struct{} // The underlying channel
}

func NewAsyncCond() *AsyncCond {
	return &AsyncCond{
		ch: make(chan struct{}, 1),
	}
}

// Signal signals that it is OK for another goroutine to continue. Does not block if the signal has already been set
func (c *AsyncCond) Signal() {
	select {
	case c.ch <- struct{}{}:
	default:
	}
}

// Wait waits for the condition to be signalled, if it hasn't already.
func (c *AsyncCond) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ch:
		return nil
	}
}

// WaitChan returns a channel for use in select statements that can be read from when the cond is signalled
func (c *AsyncCond) WaitChan() <-chan struct{} {
	return c.ch
}

// ------------------------------------------------------------------------------------------------------------------ //

// ContextWaitGroup allows WaitGroup semantics while also providing a context to cut a wait short if the context is cancelled.
type ContextWaitGroup struct {
	l *sync.RWMutex
	c *ContextCond
	v atomic.Int32
}

// NewContextWaitGroup returns a pointer to a new ContextWaitGroup instance.
func NewContextWaitGroup() *ContextWaitGroup {
	l := &sync.RWMutex{}
	return &ContextWaitGroup{
		l: l,
		c: NewContextCond(l),
		v: atomic.Int32{},
	}
}

// Add adds the provided delta to the wait group's value
func (c *ContextWaitGroup) Add(delta int) {
	c.l.RLock()
	defer c.l.RUnlock()

	if new := c.v.Add(int32(delta)); new == 0 {
		c.c.Signal()
	}
}

// Done reduces the wait group's value by one.
func (c *ContextWaitGroup) Done() {
	c.Add(-1)
}

// Wait waits until either the wait group's value hits 0, or the provided context is cancelled.
// Returns the error from the context if the context is cancelled.
func (c *ContextWaitGroup) Wait(ctx context.Context) error {
	c.l.Lock()
	defer c.l.Unlock()

	for c.v.Load() > 0 {
		if err := c.c.Wait(ctx); err != nil {
			return err
		}
	}

	return nil
}
