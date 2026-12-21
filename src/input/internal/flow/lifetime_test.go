package flow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLifetime_CancelsStoppingContext_WhenParentContextCancelled(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(t.Context())
	l := newLifetime(ctx)

	// Act
	cancel()

	// Assert
	_, ok := <-l.StoppingContext.Done()
	assert.False(t, ok)
}

func TestLifetime_CancelsStoppingContext_WhenIsStoppingSet(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopping()

	// Assert
	_, ok := <-l.StoppingContext.Done()
	assert.False(t, ok)
}

func TestLifetime_CancelsStoppingContext_WhenIsStoppedSet(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopped()

	// Assert
	_, ok := <-l.StoppingContext.Done()
	assert.False(t, ok)
}

func TestLifetime_CancelsStoppedContext_WhenParentContextCancelled(t *testing.T) {
	// Arrange
	ctx, cancel := context.WithCancel(t.Context())
	l := newLifetime(ctx)

	// Act
	cancel()

	// Assert
	_, ok := <-l.StoppedContext.Done()
	assert.False(t, ok)
}

func TestLifetime_CancelsStoppedContext_WhenIsStoppedSet(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopped()

	// Assert
	_, ok := <-l.StoppedContext.Done()
	assert.False(t, ok)
}

func TestIsStopping_ReturnsTrue_WhenAppIsStopping(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopping()

	// Assert
	v := l.IsStopping()
	assert.True(t, v)
}

func TestIsStopping_ReturnsFalse_WhenAppIsStopped(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopping()
	l.setStopped()

	// Assert
	v := l.IsStopping()
	assert.False(t, v)
}

func TestIsStopping_ReturnsFalse_WhenAppIsRunning(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Assert
	v := l.IsStopping()
	assert.False(t, v)
}

func TestIsStopped_ReturnsTrue_WhenAppIsStopped(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopping()
	l.setStopped()

	// Assert
	v := l.IsStopped()
	assert.True(t, v)
}

func TestIsStopped_ReturnsFalse_WhenAppIsStopping(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Act
	l.setStopping()

	// Assert
	v := l.IsStopped()
	assert.False(t, v)
}

func TestIsStopped_ReturnsFalse_WhenAppIsRunning(t *testing.T) {
	// Arrange
	l := newLifetime(t.Context())

	// Assert
	v := l.IsStopped()
	assert.False(t, v)
}
