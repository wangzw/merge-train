package github

import (
	"errors"
	"sync"
	"time"
)

const (
	defaultPerTick     = 64
	defaultQuotaLimit  = 5000
	defaultReserveMin  = 200
	defaultBackoffMax  = 20 * time.Second
	quotaRefillShare   = 0.8
	quotaWindowSeconds = 3600.0
)

// Budget configures the shared request budget. Its zero value uses a per-view
// tick limit of 64 requests, an initial quota of 5000 tokens refilled at 80% of
// the quota per hour, a reserve of the larger of 10% of the quota and 200
// tokens, and a 20-second backoff ceiling.
type Budget struct {
	perTick    int
	limit      int64
	reserve    int64
	backoffMax time.Duration
}

type requestPurpose int

const (
	discovery requestPurpose = iota
	judgment
	write
	emergency
)

var errBudgetExhausted = errors.New("request budget exhausted")

type tickCounter struct {
	mu      sync.Mutex
	perTick int
	used    int
}

func newTickCounter(perTick int) *tickCounter {
	if perTick <= 0 {
		perTick = defaultPerTick
	}
	return &tickCounter{perTick: perTick}
}

func (t *tickCounter) allows() bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used < t.perTick
}

func (t *tickCounter) record() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.used++
	t.mu.Unlock()
}

func (t *tickCounter) count() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.used
}

func resolveBudget(b Budget) (perTick int, limit, reserve int64, refillPerSecond float64, backoffMax time.Duration) {
	perTick = b.perTick
	if perTick <= 0 {
		perTick = defaultPerTick
	}
	limit = b.limit
	if limit <= 0 {
		limit = defaultQuotaLimit
	}
	reserve = b.reserve
	if reserve <= 0 {
		reserve = defaultReserve(limit)
	}
	refillPerSecond = quotaRefillShare * float64(limit) / quotaWindowSeconds
	backoffMax = b.backoffMax
	if backoffMax <= 0 {
		backoffMax = defaultBackoffMax
	}
	return perTick, limit, reserve, refillPerSecond, backoffMax
}

func defaultReserve(limit int64) int64 {
	reserve := limit * 10 / 100
	if reserve < defaultReserveMin {
		reserve = defaultReserveMin
	}
	return reserve
}
