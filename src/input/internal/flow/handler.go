package flow

import (
	"log/slog"
	"slices"
	"uuid"
)

// Represents a function that executes to handle a message passing through a flow pipeline
type handler struct {
	id         string
	name       string
	handleFunc func(*Lifetime, handlerContext, []*message) []*handlerResult
}

func (h *handler) handle(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
	return h.handleFunc(l, hCtx, msgs)
}

type endHandleFunc[Tin any] func(*Lifetime, EndHandlerContext[Tin], *Message[Tin]) *EndHandlerResult
type batchEndHandleFunc[Tin any] func(*Lifetime, EndHandlerContext[Tin], []*Message[Tin]) []*EndHandlerResult
type handleFunc[Tin, Tout any] func(*Lifetime, HandlerContext[Tin, Tout], *Message[Tin]) *HandlerResult[Tout]
type batchHandleFunc[Tin, Tout any] func(*Lifetime, HandlerContext[Tin, Tout], []*Message[Tin]) []*HandlerResult[Tout]
type splitHandleFunc[Tin any] func(*Lifetime, SplitHandlerContext[Tin], *Message[Tin]) *SplitHandlerResult
type batchSplitHandleFunc[Tin any] func(*Lifetime, SplitHandlerContext[Tin], []*Message[Tin]) []*SplitHandlerResult

// Creates an end handler ie one that completes a flow with no follow-on outputs
func newEndHandler[Tin any](name string, f func(*Lifetime, EndHandlerContext[Tin], *Message[Tin]) *EndHandlerResult) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			if result := f(l, (EndHandlerContext[Tin])(hCtx), (*Message[Tin])(msgs[0])); result == nil {
				return make([]*handlerResult, 0)
			} else {
				return []*handlerResult{
					(*handlerResult)(result),
				}
			}
		},
	}
}

// Creates a batched end handler that receives batches instead of single messages
func newBatchEndHandler[Tin any](name string, f func(*Lifetime, EndHandlerContext[Tin], []*Message[Tin]) []*EndHandlerResult) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			conv := make([]*Message[Tin], len(msgs))
			for i := range len(msgs) {
				conv[i] = (*Message[Tin])(msgs[i])
			}

			if result := f(l, (EndHandlerContext[Tin])(hCtx), conv); result != nil {
				resConv := make([]*handlerResult, len(result))
				for i := range len(result) {
					resConv[i] = (*handlerResult)(result[i])
				}
				return resConv
			} else {
				return make([]*handlerResult, 0)
			}
		},
	}
}

// Creates a new standard handler ie. one that receives one message and returns one message for the next step in the pipeline
func newHandler[Tin, Tout any](name string, f func(*Lifetime, HandlerContext[Tin, Tout], *Message[Tin]) *HandlerResult[Tout]) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			if result := f(l, (HandlerContext[Tin, Tout])(hCtx), (*Message[Tin])(msgs[0])); result != nil {
				return []*handlerResult{
					(*handlerResult)(result),
				}
			} else {
				return make([]*handlerResult, 0)
			}
		},
	}
}

// Creates a batched standard handler
func newBatchHandler[Tin, Tout any](name string, f func(*Lifetime, HandlerContext[Tin, Tout], []*Message[Tin]) []*HandlerResult[Tout]) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			conv := make([]*Message[Tin], len(msgs))
			for i := range len(msgs) {
				conv[i] = (*Message[Tin])(msgs[i])
			}

			if result := f(l, (HandlerContext[Tin, Tout])(hCtx), conv); result != nil {
				resConv := make([]*handlerResult, len(result))
				for i := range len(result) {
					resConv[i] = (*handlerResult)(result[i])
				}
				return resConv
			} else {
				return make([]*handlerResult, 0)
			}
		},
	}
}

// Creates a split handler ie. one that has one input pipe and sends messages to two or more output pipes
func newSplitHandler[Tin any](name string, f func(*Lifetime, SplitHandlerContext[Tin], *Message[Tin]) *SplitHandlerResult) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			if result := f(l, (SplitHandlerContext[Tin])(hCtx), (*Message[Tin])(msgs[0])); result != nil {
				return []*handlerResult{
					(*handlerResult)(result),
				}
			} else {
				return make([]*handlerResult, 0)
			}
		},
	}
}

// Creates a batched split handler
func newBatchSplitHandler[Tin any](name string, f func(*Lifetime, SplitHandlerContext[Tin], []*Message[Tin]) []*SplitHandlerResult) *handler {
	return &handler{
		id:   uuid.New().String(),
		name: name,
		handleFunc: func(l *Lifetime, hCtx handlerContext, msgs []*message) []*handlerResult {
			conv := make([]*Message[Tin], len(msgs))
			for i := range len(msgs) {
				conv[i] = (*Message[Tin])(msgs[i])
			}
			if result := f(l, (SplitHandlerContext[Tin])(hCtx), conv); result != nil {
				resConv := make([]*handlerResult, len(result))
				for i := range len(result) {
					resConv[i] = (*handlerResult)(result[i])
				}
				return resConv
			} else {
				return make([]*handlerResult, 0)
			}
		},
	}
}

// Represents a message sent to a handler. Uses `any` for the value internally to avoid issues with generics, but the type conversions
// are guaranteed to be safe due to the generic constraints on the fluent API
type message struct {
	id    string
	value any
}

// Message represents a piece of data sent to a handler for processing.
// Use Value() to get the content of the message.
type Message[T any] message

// NewMessage returns a pointer to a Message object with the provided data and a random ID.
func NewMessage[T any](data T) *Message[T] {
	return &Message[T]{
		id:    uuid.New().String(),
		value: data,
	}
}

// Value returns the content of the message.
func (m *Message[T]) Value() T {
	return m.value.(T)
}

// ResultValue represents part of the result of a call to a handler.
// You shouldn't construct this directly, use the ResultValue method on the SplitHandlerContext object instead.
type ResultValue struct {
	Value    any
	FlowName string // The name of the flow to which this result is sent - important for split handlers
}

// The internal representation of the overall result of any handler execution.
// The results of all handler types can be fit into this shape, as long as they're used correctly elsewhere.
type handlerResult struct {
	id      string        // ID of the message that was sent to the handler
	err     error         // Any error that occured as a result of handling the message
	results []ResultValue // All of the result values for this message - split handlers can have multiple values that are sent to different flows
}

// EndHandlerResult is the result of an end handler, indicating whether handling was successful or not.
type EndHandlerResult handlerResult

// Error returns the error for the result if the handler failed, or nil if it was successful.
func (r *EndHandlerResult) Error() error {
	return r.err
}

// HandlerResult is the result of a standard handler, indicating whether handling was successful
// and if it was, the value of the result.
// Tout is the type of data contained in the result.
type HandlerResult[Tout any] handlerResult

// Results returns a collection of result values returned by the handler and the names of the flows
// to which they were sent. If the next handler is a continuation of the current flow, the name
// of the following flow will be the same as the current flow.
func (r *HandlerResult[Tout]) Results() []Tout {
	results := make([]Tout, 0, len(r.results))
	for _, v := range r.results {
		results = append(results, v.Value.(Tout))
	}

	return results
}

// Error returns the error for the result if the handler failed, or nil if it was successful.
func (r *HandlerResult[Tout]) Error() error {
	return r.err
}

// SplitHandlerResult is the result of a split handler, indicating whether handling was successful
// and if it was, what result values should be sent to which follow-on flows.
type SplitHandlerResult handlerResult

// Results returns a collection of result values for the handler, containing the value of the result
// and the name of the flow it was sent to.
func (r *SplitHandlerResult) Results() []ResultValue {
	return r.results
}

// Error returns the error for the result if the handler failed, or nil if it was successful.
func (r *SplitHandlerResult) Error() error {
	return r.err
}

// This is sent to handlers along with messages to give contextual information about the flow in
// which this handler is executing, as well as access to shared resources and methods for creating
// result objects.
type handlerContext struct {
	Logger *slog.Logger // Logger is the logger for the application, and should be used for any required logging inside handlers.

	currentFlow string
	nextFlows   []string
}

// EndHandlerContext provides access to contextual information about the flow in which an end handler is executing.
// It also provides a method for creating a result object to return from the handler.
// Tin is the type of data that is sent to the handler.
type EndHandlerContext[Tin any] handlerContext

// NewEndHandlerContext returns an EndHandlerContext object for use in tests.
func NewEndHandlerContext[Tin any](currentFlow string) EndHandlerContext[Tin] {
	return EndHandlerContext[Tin]{
		Logger:      slog.Default(),
		currentFlow: currentFlow,
		nextFlows:   make([]string, 0),
	}
}

// CurrentFlow returns the name of the flow that the current handler is executing in.
func (c *EndHandlerContext[Tin]) CurrentFlow() string {
	return c.currentFlow
}

// Error returns an EndHandlerResult to return from the handler, for the provided message and error
// that occured during execution. For a successful result, you can return nil from a non-batched end
// handler or simply omit it from the returned slice for a batched handler.
func (c *EndHandlerContext[Tin]) Error(m *Message[Tin], err error) *EndHandlerResult {
	return &EndHandlerResult{
		id:      m.id,
		err:     err,
		results: make([]ResultValue, 0),
	}
}

// Errors returns a slice of EndHandlerResult objects where processing of every input message failed
// with the provided error.
// Returning a success or error result is optional - you can halt the execution of the flow by simply
// not returning a result.
func (c *EndHandlerContext[Tin]) Errors(m []*Message[Tin], err error) []*EndHandlerResult {
	results := make([]*EndHandlerResult, 0, len(m))
	for _, v := range m {
		results = append(results, c.Error(v, err))
	}
	return results
}

// HandlerContext provides access to contextual information about the flow in which a handler is executing.
// It also provides methods for creating a result object to return from the handler.
// Tin is the type of data that is sent to the handler, while Tout is the type of data that is returned by the handler.
type HandlerContext[Tin, Tout any] handlerContext

// NewHandlerContext returns a HandlerContext object for use in tests.
func NewHandlerContext[Tin, Tout any](currentFlow string, nextFlow string, nextFlows ...string) HandlerContext[Tin, Tout] {
	next := []string{nextFlow}
	next = slices.Concat(next, nextFlows)
	return HandlerContext[Tin, Tout]{
		Logger:      slog.Default(),
		currentFlow: currentFlow,
		nextFlows:   next,
	}
}

// CurrentFlow returns the name of the flow that the current handler is executing in.
func (c *HandlerContext[Tin, Tout]) CurrentFlow() string {
	return c.currentFlow
}

// Success returns a HandlerResult object for the successful handling of a message, for the provided
// input message and one or more result values.
// Returning a success or error result is optional - you can halt the execution of the flow by simply
// not returning a result.
func (c *HandlerContext[Tin, Tout]) Success(m *Message[Tin], values ...Tout) *HandlerResult[Tout] {
	results := make([]ResultValue, 0, len(values))
	for _, v := range values {
		result := ResultValue{
			Value:    v,
			FlowName: c.nextFlows[0],
		}
		results = append(results, result)
	}
	return &HandlerResult[Tout]{
		id:      m.id,
		err:     nil,
		results: results,
	}
}

// Error returns a HandlerResult object for a failed handling of a message, for the provided input
// message and error that occured during execution.
// Returning a success or error result is optional - you can halt the execution of the flow by simply
// not returning a result.
func (c *HandlerContext[Tin, Tout]) Error(m *Message[Tin], err error) *HandlerResult[Tout] {
	return &HandlerResult[Tout]{
		id:      m.id,
		err:     err,
		results: []ResultValue{},
	}
}

// Errors returns a slice of HandlerResult objects where processing of every input message failed
// with the provided error.
// Returning a success or error result is optional - you can halt the execution of the flow by simply
// not returning a result.
func (c *HandlerContext[Tin, Tout]) Errors(m []*Message[Tin], err error) []*HandlerResult[Tout] {
	results := make([]*HandlerResult[Tout], 0, len(m))
	for _, v := range m {
		results = append(results, c.Error(v, err))
	}
	return results
}

// SplitHandlerContext provides access to contextual information about the flow in which a split handler is executing.
// It also provides methods for creating a result object to return from the handler.
// Tin is the type of data that is sent to the handler.
type SplitHandlerContext[Tin any] handlerContext

// NewSplitHandlerContext returns a SplitHandlerContext object for use in tests.
func NewSplitHandlerContext[Tin any](currentFlow string, nextFlow string, nextFlows ...string) SplitHandlerContext[Tin] {
	next := []string{nextFlow}
	next = slices.Concat(next, nextFlows)
	return SplitHandlerContext[Tin]{
		Logger:      slog.Default(),
		currentFlow: currentFlow,
		nextFlows:   next,
	}
}

// CurrentFlow returns the name of the flow that the current handler is executing in.
func (c *SplitHandlerContext[Tin]) CurrentFlow() string {
	return c.currentFlow
}

// NextFlows returns the names of all follow-on flows which the current handler can return results for.
func (c *SplitHandlerContext[Tin]) NextFlows() []string {
	return c.nextFlows
}

// ResultValue returns a ResultValue instance for the provided value to be sent to the provided flow.
// Tout is the type of data that is sent to the provided flow - it is the reponsibility of the caller
// to ensure this type matches the types provided when configuring that flow.
func (c *SplitHandlerContext[Tin]) ResultValue[Tout any](value Tout, flowName string) ResultValue {
	return ResultValue{
		Value:    value,
		FlowName: flowName,
	}
}

// Success returns a SplitHandlerResult for the provided message with the specified value, which is
// sent to the flows with the provided names.
// Only use this method if you only want to pass the same value to every flow.
// Tout is the data type of the result.
func (c *SplitHandlerContext[Tin]) Success[Tout any](m *Message[Tin], value Tout, flowNames ...string) *SplitHandlerResult {
	result := &SplitHandlerResult{
		id:      m.id,
		err:     nil,
		results: make([]ResultValue, len(flowNames)),
	}

	for i, v := range flowNames {
		result.results[i] = ResultValue{Value: value, FlowName: v}
	}

	return result
}

// Split returns a SplitHandlerResult for the provided message with the specified results, where
// each result is a combination of a value and the name of the flow to which that value is sent.
// It is the responsibility of the caller to ensure that each value has a type that's the same as
// the type that was configured for that flow at startup.
func (c *SplitHandlerContext[Tin]) Split(m *Message[Tin], results ...ResultValue) *SplitHandlerResult {
	return &SplitHandlerResult{
		id:      m.id,
		err:     nil,
		results: results,
	}
}

// Error returns a SplitHandlerResult for the provided message where processing failed with the
// provided error.
func (c *SplitHandlerContext[Tin]) Error(m *Message[Tin], err error) *SplitHandlerResult {
	return &SplitHandlerResult{
		id:      m.id,
		err:     err,
		results: make([]ResultValue, 0),
	}
}
