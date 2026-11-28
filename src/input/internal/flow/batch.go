package flow

import "time"

// Dictates how messages are batched on the output from a pipe before being sent to a handler
type batchPolicy struct {
	number int
	period time.Duration
}

func newBatchPolicy(number int, period time.Duration) *batchPolicy {
	return &batchPolicy{
		number: number,
		period: period,
	}
}
