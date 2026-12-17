package train

import (
	"context"
	"sync/atomic"
)

type cancelableLock struct {
	token   chan struct{}
	waiters atomic.Int32
}

func newCancelableLock() *cancelableLock {
	return &cancelableLock{token: make(chan struct{}, 1)}
}

func (l *cancelableLock) tryLock() (func(), bool) {
	if l == nil {
		return nil, false
	}
	select {
	case l.token <- struct{}{}:
		return func() { <-l.token }, true
	default:
		return nil, false
	}
}

func (l *cancelableLock) lock(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case l.token <- struct{}{}:
	default:
		l.waiters.Add(1)
		defer l.waiters.Add(-1)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case l.token <- struct{}{}:
		}
	}
	if err := ctx.Err(); err != nil {
		<-l.token
		return nil, err
	}
	return func() { <-l.token }, nil
}

func (l *cancelableLock) waiting() int32 {
	if l == nil {
		return 0
	}
	return l.waiters.Load()
}

func (l *cancelableLock) held() bool {
	if l == nil {
		return false
	}
	return len(l.token) == 1
}
