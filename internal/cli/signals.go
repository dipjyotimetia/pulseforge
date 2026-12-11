package cli

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// signalContext is cancelled on the first SIGINT or SIGTERM, so a run can
// stop its load and still write its evidence (judged invalid). The first
// signal also restores the default handling: a second one kills the
// process at once. The watcher goroutine ends when the context does, on a
// signal, on parent's end or on stop.
func signalContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop()
	}()
	return ctx, stop
}
