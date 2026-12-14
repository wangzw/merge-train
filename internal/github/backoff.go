package github

import (
	"math/rand/v2"
	"time"
)

const backoffBase = time.Second

func fullJitter(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(limit) + 1))
}

func (g *gate) backoffCapLocked() time.Duration {
	d := backoffBase
	for i := 0; i < g.backoffAttempt; i++ {
		if d >= g.backoffMax {
			return g.backoffMax
		}
		if d > g.backoffMax/2 {
			return g.backoffMax
		}
		d *= 2
	}
	if d > g.backoffMax {
		return g.backoffMax
	}
	return d
}

func (g *gate) enterBackoffLocked(at time.Time) {
	if at.IsZero() {
		at = g.now()
	}
	capDelay := g.backoffCapLocked()
	delay := g.jitter(capDelay)
	if delay < 0 {
		delay = 0
	}
	if delay > capDelay {
		delay = capDelay
	}
	if delay > g.backoffMax {
		delay = g.backoffMax
	}
	g.backoff = delay
	g.backoffUntil = at.Add(delay)
	g.backoffAttempt++
	g.probeInFlight = false
	g.probeWaiter = nil
}

func (g *gate) clearBackoffLocked() {
	g.backoffAttempt = 0
	g.backoff = 0
	g.backoffUntil = time.Time{}
	g.probeInFlight = false
	g.probeWaiter = nil
}
