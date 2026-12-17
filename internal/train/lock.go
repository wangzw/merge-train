package train

import "context"

type cancelableLock chan struct{}

func newCancelableLock() cancelableLock {
	return make(cancelableLock, 1)
}

func (l cancelableLock) lock(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case l <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		<-l
		return nil, err
	}
	return func() { <-l }, nil
}
