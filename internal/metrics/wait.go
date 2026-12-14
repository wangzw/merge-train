package metrics

import (
	"context"
	"sync/atomic"
	"time"
)

// WaitMeter accumulates the actual wait time of one request. It is safe for
// concurrent use.
type WaitMeter struct {
	nanos atomic.Int64
}

// NewWaitMeter returns a zero-valued WaitMeter.
func NewWaitMeter() *WaitMeter {
	return &WaitMeter{}
}

// AddWait adds d to the accumulated wait. A nil receiver ignores the call.
func (w *WaitMeter) AddWait(d time.Duration) {
	if w == nil {
		return
	}
	w.nanos.Add(int64(d))
}

// Total returns the accumulated wait. A nil receiver returns zero.
func (w *WaitMeter) Total() time.Duration {
	if w == nil {
		return 0
	}
	return time.Duration(w.nanos.Load())
}

type waitMeterKey struct{}

// WithWaitMeter returns a child context carrying w. A nil w shadows any meter
// inherited from ctx, making WaitMeterFrom return nil.
func WithWaitMeter(ctx context.Context, w *WaitMeter) context.Context {
	return context.WithValue(ctx, waitMeterKey{}, w)
}

// WaitMeterFrom returns the WaitMeter carried by ctx, or nil when none is set.
func WaitMeterFrom(ctx context.Context) *WaitMeter {
	if ctx == nil {
		return nil
	}
	w, _ := ctx.Value(waitMeterKey{}).(*WaitMeter)
	return w
}
