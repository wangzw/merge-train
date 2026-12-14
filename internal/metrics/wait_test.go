package metrics

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

type waitTestContextKey struct{}

// TestWaitMeterSequentialAccumulates checks AddWait sums durations and Total reports them exactly.
func TestWaitMeterSequentialAccumulates(t *testing.T) {
	w := NewWaitMeter()
	if got := w.Total(); got != 0 {
		t.Fatalf("initial total = %v, want 0", got)
	}
	durations := []time.Duration{150 * time.Millisecond, 250 * time.Millisecond, time.Nanosecond, 2 * time.Hour}
	var want time.Duration
	for _, d := range durations {
		w.AddWait(d)
		want += d
		if got := w.Total(); got != want {
			t.Errorf("total after %v = %v, want %v", d, got, want)
		}
	}
	if got := w.Total(); got != want {
		t.Fatalf("final total = %v, want %v", got, want)
	}
}

// TestWaitMeterConcurrentAddAndRead checks concurrent AddWait and Total calls are race-free and exact.
func TestWaitMeterConcurrentAddAndRead(t *testing.T) {
	w := NewWaitMeter()
	const (
		writers       = 8
		addsPerWriter = 100
		readers       = 4
	)
	unit := 3 * time.Millisecond
	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	for range readers {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = w.Total()
					ctx := WithWaitMeter(context.Background(), w)
					if WaitMeterFrom(ctx) != w {
						t.Error("context lookup lost the wait meter")
					}
					runtime.Gosched()
				}
			}
		}()
	}
	var writersWG sync.WaitGroup
	for range writers {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			for range addsPerWriter {
				w.AddWait(unit)
			}
		}()
	}
	writersWG.Wait()
	close(stop)
	readerWG.Wait()
	want := time.Duration(writers*addsPerWriter) * unit
	if got := w.Total(); got != want {
		t.Fatalf("total = %v, want %v", got, want)
	}
}

// TestWaitMeterContextLookup checks context propagation, shadowing with nil, and missing meters.
func TestWaitMeterContextLookup(t *testing.T) {
	base := context.Background()
	if got := WaitMeterFrom(base); got != nil {
		t.Fatalf("WaitMeterFrom(background) = %v, want nil", got)
	}
	w := NewWaitMeter()
	parent := WithWaitMeter(base, w)
	if got := WaitMeterFrom(parent); got != w {
		t.Fatalf("WaitMeterFrom(parent) = %p, want %p", got, w)
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	ctx = context.WithValue(ctx, waitTestContextKey{}, "value")
	if got := WaitMeterFrom(ctx); got != w {
		t.Fatalf("WaitMeterFrom(derived) = %p, want %p", got, w)
	}
	shadowed := WithWaitMeter(ctx, nil)
	if got := WaitMeterFrom(shadowed); got != nil {
		t.Fatalf("WaitMeterFrom(shadowed) = %p, want nil", got)
	}
	if got := WaitMeterFrom(WithWaitMeter(shadowed, nil)); got != nil {
		t.Fatalf("WaitMeterFrom(re-shadowed) = %p, want nil", got)
	}
	if got := WaitMeterFrom(parent); got != w {
		t.Fatalf("parent meter changed after shadowing: %p, want %p", got, w)
	}
	cancel()
	if got := WaitMeterFrom(ctx); got != w {
		t.Fatalf("WaitMeterFrom(cancelled context) = %p, want %p", got, w)
	}
}

// TestWaitMeterNilReceiverIsSafe checks nil receiver calls are no-ops and return zero.
func TestWaitMeterNilReceiverIsSafe(t *testing.T) {
	var w *WaitMeter
	w.AddWait(time.Second)
	if got := w.Total(); got != 0 {
		t.Fatalf("nil Total() = %v, want 0", got)
	}
}
