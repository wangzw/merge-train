package host

import (
	"context"
	"fmt"
	"io"
	"os"
	"syscall"
)

func signalContext(parent context.Context, signals <-chan os.Signal, exit func(int)) context.Context {
	return signalContextWithOutput(parent, signals, exit, os.Stderr)
}

func signalContextWithOutput(parent context.Context, signals <-chan os.Signal, exit func(int), output io.Writer) context.Context {
	if parent == nil {
		parent = context.Background()
	}
	if output == nil {
		output = io.Discard
	}
	ctx, cancel := context.WithCancel(parent)
	go func() {
		defer cancel()
		if !waitStopSignal(parent, signals) {
			return
		}
		cancel()
		if !waitStopSignal(parent, signals) {
			return
		}
		_, _ = fmt.Fprintln(output, "interrupted: received a second stop signal")
		if exit != nil {
			exit(130)
		}
	}()
	return ctx
}

func waitStopSignal(ctx context.Context, signals <-chan os.Signal) bool {
	for {
		if ctx.Err() != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case sig, ok := <-signals:
			if !ok {
				return false
			}
			if !isStopSignal(sig) {
				continue
			}
			if ctx.Err() != nil {
				return false
			}
			return true
		}
	}
}

func isStopSignal(sig os.Signal) bool {
	return sig == syscall.SIGTERM || sig == syscall.SIGINT || sig == os.Interrupt
}
