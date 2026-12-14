// Package clock provides the time source used by the service.
package clock

import "time"

// Clock is the time source used by train and observe.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// After returns a channel that receives the time after d elapses.
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now()
}

func (realClock) After(d time.Duration) <-chan time.Time {
	return time.After(d)
}

// Real returns a Clock backed by the standard library time functions.
func Real() Clock {
	return realClock{}
}

var _ Clock = Real()
