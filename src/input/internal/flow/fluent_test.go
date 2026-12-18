//go:build unit

package flow

import (
	"context"
	"dhickie/benthos-sqs-fifo/src/input/internal/test/wait"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFluentApi_CanCreateSimpleHandler(t *testing.T) {
	// Arrange
	in := buildHandlerMessages([]int{1})
	expectedOut := "1"
	n := uuid.New().String()
	f := func(_ *Lifetime, c HandlerContext[int, string], i *Message[int]) *HandlerResult[string] {
		return c.Success(i, strconv.Itoa(i.Value()))
	}
	h := Handler[int, string](n).
		WithHandleFunc(f)
	built := h.build()

	// Act
	result := built.handle(newLifetime(t.Context()), hCtx, in)

	// Assert
	assert.Equal(t, n, h.name)
	assert.Len(t, result, 1)
	assert.Equal(t, in[0].id, result[0].id)
	assert.Equal(t, []ResultValue{{value: expectedOut, flowName: hCtx.currentFlow}}, result[0].results)
	assert.NoError(t, result[0].err)
}

func TestFluentApi_CanCreateBatchHandler(t *testing.T) {
	// Arrange
	in := buildHandlerMessages([]int{1, 2, 3})
	expectedOut := []string{"1", "2", "3"}
	n := uuid.New().String()
	f := func(_ *Lifetime, c HandlerContext[int, string], i []*Message[int]) []*HandlerResult[string] {
		results := make([]*HandlerResult[string], 0)
		for _, v := range i {
			results = append(results, c.Success(v, strconv.Itoa(v.Value())))
		}

		return results
	}
	h := Handler[int, string](n).
		WithBatching(3, time.Second).
		WithHandleFunc(f)
	built := h.build()

	// Act
	result := built.handle(newLifetime(t.Context()), hCtx, in)

	// Assert
	assert.Equal(t, n, h.name)
	assert.Len(t, result, 3)
	for i := range in {
		assert.Equal(t, in[i].id, result[i].id)
		assert.Equal(t, []ResultValue{{value: expectedOut[i], flowName: hCtx.currentFlow}}, result[i].results)
		assert.NoError(t, result[i].err)
	}
}

func TestFluentApi_CanCreateRetriedHandler(t *testing.T) {
	// Arrange
	n := uuid.New().String()
	maxA := 2
	retryPeriod := time.Second

	// Act
	h := Handler[int, string](n).
		WithMaxAttempts(maxA).
		WithRetryPeriod(retryPeriod).
		WithErrorFlow(
			Flow[int]("errorFlow").
				WithHandler(
					EndHandler[int]("errorHandler").
						WithHandleFunc(nullHandler[int]("nullErrorHandler")),
				),
		).
		WithHandleFunc(itoa)

	// Assert
	assert.Equal(t, maxA, *h.maxAttempts)
	assert.Equal(t, retryPeriod, *h.retryPeriod)
	assert.NotNil(t, h.errorFlow)
}

func TestFluentApi_CanCreateRetriedHandler_WhenMixedWithBatchConfig(t *testing.T) {
	// Arrange
	n := uuid.New().String()
	maxA := 2
	retryPeriod := time.Second

	// Act
	h := Handler[int, string](n).
		WithMaxAttempts(maxA).
		WithRetryPeriod(retryPeriod).
		WithBatching(2, time.Minute).
		WithErrorFlow(
			Flow[int]("errorFlow").
				WithHandler(
					EndHandler[int]("errorHandler").
						WithHandleFunc(nullHandler[int]("nullErrorHandler")),
				),
		).
		WithHandleFunc(batchItoa)

	// Assert
	assert.Equal(t, maxA, *h.maxAttempts)
	assert.Equal(t, retryPeriod, *h.retryPeriod)
	assert.NotNil(t, h.errorFlow)
}

func TestFluentApi_CanCreateApp_WithBatchedFlow(t *testing.T) {
	// Arrange
	aName := uuid.New().String()
	fName := uuid.New().String()
	hName1 := uuid.New().String()
	hName2 := uuid.New().String()
	in := []int{123, 456, 789}
	expectedOut := []string{"321", "654", "987"}
	actualOut := make([]string, 3)

	finishedChan := make(chan struct{}, 1)
	tr := NewManualTrigger[int]()
	f := Flow[int](fName).
		WithHandler(
			Handler[int, string](hName1).
				WithBatching(3, time.Second).
				WithHandleFunc(batchItoa),
		).
		WithHandler(
			EndHandler[string](hName2).
				WithBatching(3, time.Second).
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], in []*Message[string]) []*EndHandlerResult {
					for i := range in {
						actualOut[i] = reverse(in[i].Value())
					}
					finishedChan <- struct{}{}

					return nil
				}),
		).
		WithTrigger(tr)
	a, err := App(t.Context(), aName).
		WithFlow(f).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Stop(t.Context())

	// Act
	tr.Trigger(t.Context(), in...)
	<-finishedChan

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, expectedOut, actualOut)
	assert.Equal(t, fName, f.name)
}

func TestFluentApi_CanCreateApp_WithSimpleFlow(t *testing.T) {
	// Arrange
	in := 123
	expectedOut := "321"
	resultChan := make(chan string, 1)

	tr := NewManualTrigger[int]()
	a := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("myFlow").
				WithHandler(
					Handler[int, string]("handler1").
						WithHandleFunc(itoa),
				).
				WithHandler(
					EndHandler[string]("handler2").
						WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
							resultChan <- reverse(i.Value())
							return nil
						}),
				).
				WithTrigger(tr),
		)
	built, err := a.Build()
	if err != nil {
		t.Fatal(err)
	}

	defer built.Stop(t.Context())

	// Act
	require.NoError(t, tr.Trigger(t.Context(), in))
	actualOut := <-resultChan

	// Assert
	assert.Equal(t, expectedOut, actualOut)
}

func TestFluentApi_CanCreateApp_WithHandlerThatReturnsMultipleResults(t *testing.T) {
	// Arrange
	in := 123
	expectedOut := []string{"321", "421"}
	resultChan := make(chan string, 1)

	tr := NewManualTrigger[int]()
	a := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("myFlow").
				WithHandler(
					Handler[int, string]("handler1").
						WithHandleFunc(func(_ *Lifetime, c HandlerContext[int, string], i *Message[int]) *HandlerResult[string] {
							return c.Success(i, strconv.Itoa(i.Value()), strconv.Itoa(i.Value()+1))
						}),
				).
				WithHandler(
					EndHandler[string]("handler2").
						WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
							resultChan <- reverse(i.Value())
							return nil
						}),
				).
				WithTrigger(tr),
		)
	built, err := a.Build()
	if err != nil {
		t.Fatal(err)
	}

	defer built.Stop(t.Context())

	// Act
	require.NoError(t, tr.Trigger(t.Context(), in))
	actualOut1 := <-resultChan
	actualOut2 := <-resultChan

	// Assert
	assert.Equal(t, expectedOut[0], actualOut1)
	assert.Equal(t, expectedOut[1], actualOut2)
}

func TestFluentApi_CanCreateApp_WhichRetriesFailures(t *testing.T) {
	// Arrange
	aName := uuid.New().String()
	fName := uuid.New().String()
	hName1 := uuid.New().String()
	hName2 := uuid.New().String()

	attemptNo := 0
	in := 123
	expectedOut := "321"

	var actualOut string
	mu := &sync.Mutex{}
	cond := sync.NewCond(mu)
	mu.Lock()
	defer mu.Unlock()

	tr := NewManualTrigger[int]()
	a := App(t.Context(), aName).
		WithFlow(
			Flow[int](fName).
				WithHandler(
					Handler[int, string](hName1).
						WithHandleFunc(itoa),
				).
				WithHandler(
					EndHandler[string](hName2).
						WithMaxAttempts(2).
						WithRetryPeriod(time.Microsecond).
						WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
							mu.Lock()
							defer mu.Unlock()

							if attemptNo == 0 {
								attemptNo++
								return c.Error(i, errors.New("uh oh"))
							}
							attemptNo++

							actualOut = reverse(i.Value())
							cond.Signal()

							return nil
						}),
				).
				WithTrigger(tr),
		)
	built, err := a.Build()
	if err != nil {
		t.Fatal(err)
	}

	defer built.Stop(t.Context())

	// Act
	require.NoError(t, tr.Trigger(t.Context(), in))
	cond.Wait()

	// Assert
	assert.Equal(t, expectedOut, actualOut)
	assert.Equal(t, 2, attemptNo)
}

func TestFluentApi_CanCreateApp_WhichTriggersErrorFlow(t *testing.T) {
	// Arrange
	in := 123
	expectedOut := "321"

	var actualOut string
	mu := &sync.Mutex{}
	cond := sync.NewCond(mu)
	mu.Lock()
	defer mu.Unlock()

	errTrigger := NewManualTrigger[int]()
	errFlow := Flow[int]("errorFlow").
		WithHandler(
			Handler[int, string]("itoa").
				WithHandleFunc(itoa),
		).
		WithHandler(
			EndHandler[string]("reverse").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
					mu.Lock()
					defer mu.Unlock()

					actualOut = reverse(i.Value())
					cond.Signal()
					return nil
				}),
		).
		WithTrigger(errTrigger)

	mainTrigger := NewManualTrigger[int]()
	a := App(t.Context(), "testApp").
		WithFlow(
			Flow[int]("mainFlow").
				WithHandler(
					EndHandler[int]("throwingHandler").
						WithMaxAttempts(1).
						WithRetryPeriod(time.Microsecond).
						WithErrorFlow(errFlow).
						WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], i *Message[int]) *EndHandlerResult {
							return c.Error(i, errors.New("uh oh"))
						}),
				).
				WithTrigger(mainTrigger),
		).
		WithFlow(errFlow) // Also test that we can use the same flow multiple times in an app

	built, err := a.Build()
	if err != nil {
		t.Fatal(err)
	}

	defer built.Stop(t.Context())

	// Act
	require.NoError(t, mainTrigger.Trigger(t.Context(), in))
	cond.Wait()
	actualOut1 := actualOut

	require.NoError(t, errTrigger.Trigger(t.Context(), in))
	cond.Wait()
	actualOut2 := actualOut

	// Assert
	assert.Equal(t, expectedOut, actualOut1)
	assert.Equal(t, expectedOut, actualOut2)
}

func TestFluentApi_CanCreateApp_WithFlowThatTriggersOtherFlow(t *testing.T) {
	// Arrange
	input := 123
	expectedOutput := "321"
	outputChan := make(chan string, 1)

	endFlow := Flow[string]("reverseFlow").
		WithHandler(
			EndHandler[string]("reverseHandler").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
					outputChan <- reverse(i.Value())
					return nil
				}),
		)
	tr := NewManualTrigger[int]()
	startFlow := Flow[int]("itoaFlow").
		WithHandler(
			Handler[int, string]("itoaHandler").
				WithHandleFunc(itoa),
		).
		WithFlow(endFlow).
		WithTrigger(tr)

	component := Component("testComponent").
		WithHandlers("reverseHandler", "itoaHandler")

	app, err := App(t.Context(), "app").
		WithFlow(startFlow).
		WithComponents(component).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	defer app.Stop(t.Context())

	// Act
	require.NoError(t, tr.Trigger(t.Context(), input))
	output := <-outputChan

	// Assert
	assert.Equal(t, expectedOutput, output)
}

func TestFluentApi_CanCreateApp_WithHandlersGroupedIntoComponents(t *testing.T) {
	// Arrange
	f1Started := make(chan struct{})
	f1Wait := make(chan struct{})
	f1Finish := make(chan struct{})
	f2Finish := make(chan struct{})
	var handler2Finish time.Time
	var handler4Finish time.Time

	tr1 := NewManualTrigger[int]()
	f1 := Flow[int]("flow1").
		WithHandler(
			Handler[int, string]("handler1").
				WithHandleFunc(itoa),
		).
		WithHandler(
			EndHandler[string]("handler2").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
					f1Started <- struct{}{}
					<-f1Wait
					handler2Finish = time.Now()
					f1Finish <- struct{}{}
					return nil
				}),
		).
		WithTrigger(tr1)
	tr2 := NewManualTrigger[int]()
	f2 := Flow[int]("flow2").
		WithHandler(
			Handler[int, string]("handler3").
				WithHandleFunc(itoa),
		).
		WithHandler(
			EndHandler[string]("handler4").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
					handler4Finish = time.Now()
					f2Finish <- struct{}{}
					return nil
				}),
		).
		WithTrigger(tr2)
	a, err := App(t.Context(), "myApp").
		WithFlow(f1).
		WithFlow(f2).
		WithComponents(
			Component("myComponent").
				WithHandlers("handler2", "handler4").
				WithConcurrency(1),
		).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	defer a.Stop(t.Context())

	// Act
	if err = tr1.Trigger(t.Context(), 123); err != nil { // Trigger the first flow and wait for handler2 to start
		t.Fatal(err)
	}
	<-f1Started

	if err = tr2.Trigger(t.Context(), 456); err != nil { // Trigger the second flow, and allow time for handler4 to fire (if something isn't working)
		t.Fatal(err)
	}
	wait.For(t.Context(), time.Second)
	f1Wait <- struct{}{}
	<-f1Finish
	<-f2Finish

	// Assert
	assert.Greater(t, handler4Finish, handler2Finish) // Assert handler 4 didn't fire while handler 2 was waiting
}

func TestFluentApi_CanCreateApp_WithSplitFlow(t *testing.T) {
	// Arrange
	input := []int{1, 2}
	expectedItoaOutput := "2"
	expectedAddOutput := 2
	itoaChan := make(chan string, 1)
	addChan := make(chan int, 1)

	branch1 := Flow[int]("itoaBranch").
		WithHandler(
			EndHandler[int]("itoaHandler").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], m *Message[int]) *EndHandlerResult {
					itoaChan <- strconv.Itoa(m.Value())
					return nil
				},
				),
		)
	branch2 := Flow[int]("addBranch").
		WithHandler(
			EndHandler[int]("addHandler").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], m *Message[int]) *EndHandlerResult {
					addChan <- m.Value() + 1
					return nil
				},
				),
		)
	tr := NewManualTrigger[int]()
	f := Flow[int]("flow1").
		WithHandler(
			SplitHandler[int]("splitHandler").
				WithFlow(branch1).
				WithFlow(branch2).
				WithHandleFunc(func(_ *Lifetime, c SplitHandlerContext[int], m *Message[int]) *SplitHandlerResult {
					results := make([]ResultValue, 0)
					if m.Value() > 1 {
						results = append(results, c.ResultValue(m.Value(), "itoaBranch"))
					} else {
						results = append(results, c.ResultValue(m.Value(), "addBranch"))
					}

					return c.Split(m, results...)
				}),
		).
		WithTrigger(tr)
	app, err := App(t.Context(), "splitApp").
		WithFlow(f).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Stop(t.Context())

	// Act
	require.NoError(t, tr.Trigger(t.Context(), input...))
	itoaOutput := <-itoaChan
	addOutput := <-addChan

	// Assert
	assert.Equal(t, expectedItoaOutput, itoaOutput)
	assert.Equal(t, expectedAddOutput, addOutput)
}

func TestFluentApi_CanCreateApp_WithInitialHandlerState(t *testing.T) {
	// Arrange
	var result string
	finished := make(chan struct{}, 1)
	flow := Flow[int]("flow1").
		WithHandler(
			Handler[int, string]("handler1").
				WithHandleFunc(func(_ *Lifetime, c HandlerContext[int, string], msg *Message[int]) *HandlerResult[string] {
					result := strconv.Itoa(msg.Value())
					return c.Success(msg, result)
				}),
		).
		WithHandler(
			EndHandler[string]("handler2").
				WithInitialState("123").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], msg *Message[string]) *EndHandlerResult {
					result = reverse(msg.Value())
					finished <- struct{}{}
					return nil
				}),
		)
	app := App(t.Context(), "app").
		WithFlow(flow)

	// Act
	a, err := app.Build()
	require.NoError(t, err)
	defer a.Stop(t.Context())
	<-finished

	// Assert
	assert.Equal(t, "321", result)
}

func TestFluentApi_AllowsTriggeringOfFlow_WhenItIsntAMainFlow(t *testing.T) {
	// Arrange
	input := "123"
	expectedOutput := "321"
	outputChan := make(chan string, 1)

	endTrigger := NewManualTrigger[string]()
	endFlow := Flow[string]("reverseFlow").
		WithHandler(
			EndHandler[string]("reverseHandler").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[string], i *Message[string]) *EndHandlerResult {
					outputChan <- reverse(i.Value())
					return nil
				}),
		).
		WithTrigger(endTrigger)

	startFlow := Flow[int]("itoaFlow").
		WithHandler(
			Handler[int, string]("itoaHandler").
				WithHandleFunc(itoa),
		).
		WithFlow(endFlow)

	app, err := App(t.Context(), "app").
		WithFlow(startFlow).
		Build()
	require.NoError(t, err)

	defer app.Stop(t.Context())

	// Act
	require.NoError(t, endTrigger.Trigger(t.Context(), input))
	output := <-outputChan

	// Assert
	assert.Equal(t, expectedOutput, output)
}

func TestFluentApi_ReturnsErrorIfTriggerHasNotStarted(t *testing.T) {
	tr := NewManualTrigger[string]()
	assert.Error(t, tr.Trigger(t.Context(), "input"))
}

func TestFluentApi_ReturnsError_IfAppContainsHandlersWithDuplicateNames(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("flow1").
				WithHandler(
					EndHandler[int]("handler").
						WithHandleFunc(NilHandler),
				),
		).
		WithFlow(
			Flow[int]("flow2").
				WithHandler(
					EndHandler[int]("handler").
						WithHandleFunc(NilHandler),
				),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfAppContainsCircularDependency(t *testing.T) {
	// Arrange
	handlerBuilder := EndHandler[int]("handler1").
		WithHandleFunc(NilHandler)
	flow1 := Flow[int]("flow1").
		WithHandler(
			handlerBuilder,
		)
	*handlerBuilder = *EndHandler[int]("handler1").
		WithErrorFlow(flow1).
		WithHandleFunc(NilHandler)

	builder := App(t.Context(), "app").
		WithFlow(flow1)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfAppContainsNoFlows(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "app")

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfFlowContainsNoHandlers(t *testing.T) {
	// Arrange
	flow := Flow[int]("flow1")
	builder := App(t.Context(), "myApp").
		WithFlow(
			(*FlowBuilder[int, NilType])(flow),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfHandlerHasNoName(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("flow1").
				WithHandler(
					EndHandler[int]("").
						WithHandleFunc(NilHandler),
				),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfComponentHasNonExistentHandler(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("flow1").
				WithHandler(
					EndHandler[int]("handler1").
						WithHandleFunc(NilHandler),
				),
		).
		WithComponents(
			Component("component1").
				WithHandlers("handler1", "handler2"),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfComponentHasNoHandlers(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("flow1").
				WithHandler(
					EndHandler[int]("handler1").
						WithHandleFunc(NilHandler),
				),
		).
		WithComponents(
			Component("component1"),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestFluentApi_ReturnsError_IfHandlerIsPartOfMultipleComponents(t *testing.T) {
	// Arrange
	builder := App(t.Context(), "myApp").
		WithFlow(
			Flow[int]("flow1").
				WithHandler(
					EndHandler[int]("handler1").
						WithHandleFunc(NilHandler),
				),
		).
		WithComponents(
			Component("component1").WithHandlers("handler1"),
			Component("component2").WithHandlers("handler1"),
		)

	// Act
	app, err := builder.Build()

	// Assert
	assert.Nil(t, app)
	assert.Error(t, err)
}

func TestBuiltApp_WaitsForRunningHandlersToFinish_BeforeClosingApp(t *testing.T) {
	// Arrange
	startChan := make(chan struct{}, 1)
	continueChan := make(chan struct{}, 1)

	tr := NewManualTrigger[int]()
	flow := Flow[int]("flow1").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
					startChan <- struct{}{}
					<-continueChan
					return nil
				}),
		).
		WithTrigger(tr)

	app, err := App(t.Context(), "app").
		WithFlow(flow).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// Act
	require.NoError(t, tr.Trigger(t.Context(), 1))
	<-startChan

	var result bool
	stopChan := make(chan struct{}, 1)
	stoppedChan := make(chan struct{}, 1)
	go func() {
		stopChan <- struct{}{}
		result = app.Stop(t.Context())
		stoppedChan <- struct{}{}
	}()
	<-stopChan
	continueChan <- struct{}{}
	<-stoppedChan

	// Assert
	assert.True(t, result)
}

func TestBuiltApp_ForceCloses_WhenContextIsCancelled(t *testing.T) {
	// Arrange
	startedChan := make(chan struct{}, 1)
	continueChan := make(chan struct{}, 1)
	tr := NewManualTrigger[int]()
	flow := Flow[int]("flow1").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
					startedChan <- struct{}{}
					<-continueChan
					return nil
				}),
		).
		WithTrigger(tr)

	app, err := App(t.Context(), "app").
		WithFlow(flow).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// Act
	require.NoError(t, tr.Trigger(t.Context(), 1))
	<-startedChan

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := app.Stop(ctx)

	// Assert
	assert.False(t, result)
}

func TestBuiltApp_WaitsForBothHandlersBeforeStopping_WhenTheyArePartOfSameComponent(t *testing.T) {
	// Arrange
	startedChan1 := make(chan struct{}, 1)
	continueChan1 := make(chan struct{}, 1)
	startedChan2 := make(chan struct{}, 1)
	continueChan2 := make(chan struct{}, 1)
	tr1 := NewManualTrigger[int]()
	flow1 := Flow[int]("flow1").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
					startedChan1 <- struct{}{}
					<-continueChan1
					return nil
				}),
		).
		WithTrigger(tr1)
	tr2 := NewManualTrigger[int]()
	flow2 := Flow[int]("flow2").
		WithHandler(
			EndHandler[int]("handler2").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
					startedChan2 <- struct{}{}
					<-continueChan2
					return nil
				}),
		).
		WithTrigger(tr2)

	app, err := App(t.Context(), "app").
		WithFlow(flow1).
		WithFlow(flow2).
		WithComponents(
			Component("component1").
				WithConcurrency(2).
				WithHandlers("handler1", "handler2"),
		).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// Act
	require.NoError(t, tr1.Trigger(t.Context(), 1))
	require.NoError(t, tr2.Trigger(t.Context(), 1))
	<-startedChan1
	<-startedChan2

	var result bool
	stopChan := make(chan struct{}, 1)
	stoppedChan := make(chan struct{}, 1)
	go func() {
		stopChan <- struct{}{}
		result = app.Stop(t.Context())
		stoppedChan <- struct{}{}
	}()
	<-stopChan

	continueChan1 <- struct{}{}
	continueChan2 <- struct{}{}
	<-stoppedChan

	// Assert
	assert.True(t, result)
}

func TestBuiltApp_RunsStopFlow_WhenStoppingApp(t *testing.T) {
	// Arrange
	results := make([]string, 0)
	tr := NewManualTrigger[int]()
	flow := Flow[int]("stopFlow").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
					results = append(results, strconv.Itoa(msg.Value()))
					return nil
				}),
		).
		WithTrigger(tr)
	app, err := App(t.Context(), "app").
		WithFlow(flow).
		WithStopFlow(456, flow).
		Build()
	require.NoError(t, err)

	// Act
	tr.Trigger(t.Context(), 123)
	stopResult := app.Stop(t.Context())

	// Assert
	assert.True(t, stopResult) // Stopped gracefully
	assert.Len(t, results, 2)
	assert.Equal(t, "123", results[0])
	assert.Equal(t, "456", results[1])
}

func TestBuiltApp_ReturnsErrorWhenTriggeringFlow_IfAppIsStopping(t *testing.T) {
	// Arrange
	started := make(chan struct{}, 1)
	cont := make(chan struct{}, 1)
	tr := NewManualTrigger[int]()
	flow := Flow[int]("flow1").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(func(_ *Lifetime, c EndHandlerContext[int], m *Message[int]) *EndHandlerResult {
					started <- struct{}{}
					<-cont
					return nil
				}),
		).
		WithTrigger(tr)

	app, err := App(t.Context(), "app").
		WithFlow(flow).
		Build()
	if err != nil {
		t.Fatal(err)
	}

	// Act
	err = tr.Trigger(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	<-started
	go func() {
		app.Stop(t.Context())
	}()
	err = wait.Until(t.Context(), func(_ context.Context) (bool, error) {
		return *app.stopping, nil
	}, time.Duration(10)*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	err = tr.Trigger(t.Context(), 1)
	cont <- struct{}{}

	// Assert
	assert.Error(t, err)
}

func TestTimerTrigger_TriggersFlowOnSchedule(t *testing.T) {
	// Arrange
	results := make([]string, 0)
	handle := func(_ *Lifetime, c EndHandlerContext[int], msg *Message[int]) *EndHandlerResult {
		results = append(results, strconv.Itoa(msg.Value()))
		return nil
	}
	trigger := NewTimerTrigger(time.Duration(10)*time.Microsecond, 1)
	flow := Flow[int]("flow1").
		WithHandler(
			EndHandler[int]("handler1").
				WithHandleFunc(handle),
		).
		WithTrigger(trigger)
	app := App(t.Context(), "app").
		WithFlow(flow)

	// Act
	a, err := app.Build()
	if err != nil {
		t.Fatal(err)
	}
	require.NoError(t, wait.For(t.Context(), time.Duration(10)*time.Millisecond))
	require.True(t, a.Stop(t.Context()))

	// Assert
	assert.Greater(t, len(results), 50) // Free GHA runners are very slow, so we use a small number here
}

func NilHandler(_ *Lifetime, c EndHandlerContext[int], m *Message[int]) *EndHandlerResult {
	return nil
}

func itoa(_ *Lifetime, c HandlerContext[int, string], i *Message[int]) *HandlerResult[string] {
	return c.Success(i, strconv.Itoa(i.Value()))
}

func batchItoa(_ *Lifetime, c HandlerContext[int, string], i []*Message[int]) []*HandlerResult[string] {
	results := make([]*HandlerResult[string], 0)
	for _, v := range i {
		results = append(results, c.Success(v, strconv.Itoa(v.Value())))
	}

	return results
}

func reverse(i string) string {
	r := []rune(i)
	for x, y := 0, len(r)-1; x < y; x, y = x+1, y-1 {
		r[x], r[y] = r[y], r[x]
	}
	return string(r)
}

func nullHandler[Tin any](name string) endHandleFunc[Tin] {
	return func(_ *Lifetime, c EndHandlerContext[Tin], i *Message[Tin]) *EndHandlerResult {
		return nil
	}
}
