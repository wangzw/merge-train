// Package clock provides a controllable virtual clock for tests.
package clock

import (
	"context"
	"sync"
	"time"
)

// Clock is a virtual time source advanced explicitly by Advance. It is safe
// for concurrent use.
type Clock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
	changed chan struct{}
}

type waiter struct {
	deadline time.Time
	duration time.Duration
	ch       chan time.Time
}

// NewClock returns a Clock whose virtual time starts at start.
func NewClock(start time.Time) *Clock {
	return &Clock{now: start, changed: make(chan struct{})}
}

// Now returns the current virtual time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// After returns a channel that receives the current virtual time once the
// clock reaches d after the call. A non-positive d delivers immediately. The
// channel is buffered with capacity one and is never closed.
func (c *Clock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, waiter{deadline: c.now.Add(d), duration: d, ch: ch})
	c.signalLocked()
	return ch
}

// WaitForPendingAfter blocks until at least count timers registered with
// duration d remain pending, or ctx is done.
func (c *Clock) WaitForPendingAfter(ctx context.Context, d time.Duration, count int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		pending := 0
		for _, w := range c.waiters {
			if w.duration == d {
				pending++
			}
		}
		if pending >= count {
			c.mu.Unlock()
			return nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// WaitersAt returns how many registered timers have the given deadline.
func (c *Clock) WaitersAt(deadline time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, w := range c.waiters {
		if w.deadline.Equal(deadline) {
			count++
		}
	}
	return count
}

// WaitForWaiters blocks until at least count timers are registered for deadline.
func (c *Clock) WaitForWaiters(ctx context.Context, deadline time.Time, count int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		registered := 0
		for _, w := range c.waiters {
			if w.deadline.Equal(deadline) {
				registered++
			}
		}
		if registered >= count {
			c.mu.Unlock()
			return nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (c *Clock) signalLocked() {
	if c.changed == nil {
		c.changed = make(chan struct{})
		return
	}
	close(c.changed)
	c.changed = make(chan struct{})
}

// Advance moves the virtual time forward by d when d is positive and wakes
// every waiter whose deadline has been reached. A non-positive d is a no-op.
func (c *Clock) Advance(d time.Duration) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	remaining := c.waiters[:0]
	fired := false
	for _, w := range c.waiters {
		if !w.deadline.After(c.now) {
			w.ch <- c.now
			fired = true
			continue
		}
		remaining = append(remaining, w)
	}
	clear(c.waiters[len(remaining):])
	c.waiters = remaining
	if fired {
		c.signalLocked()
	}
}
