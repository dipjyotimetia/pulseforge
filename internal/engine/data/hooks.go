package data

import (
	"context"
	"errors"
	"fmt"
)

// Hook is a named callback outside the executor hot path.
type Hook struct {
	Name string
	Fn   func(ctx context.Context) error
}

// Lifecycle is the setup, teardown, and session-init hook lists.
type Lifecycle struct {
	Setup       []Hook
	Teardown    []Hook
	SessionInit []Hook
}

// SetupAll runs setup hooks in order and stops on the first error.
func (l Lifecycle) SetupAll(ctx context.Context) error {
	return runHooks(orBackground(ctx), l.Setup, false)
}

// TeardownAll runs every teardown hook. A cancelled ctx and an error from an
// earlier hook do not skip the rest, and the hooks do not see the
// cancellation. A deadline on ctx still reaches them: it is how the caller
// bounds teardown, so a hook that hangs cannot hold the run open.
func (l Lifecycle) TeardownAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	} else {
		deadline, ok := ctx.Deadline()
		ctx = context.WithoutCancel(ctx)
		if ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
	}
	return runHooks(ctx, l.Teardown, true)
}

// SessionAll runs session_init hooks in order and stops on the first error.
func (l Lifecycle) SessionAll(ctx context.Context) error {
	return runHooks(orBackground(ctx), l.SessionInit, false)
}

func orBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func runHooks(ctx context.Context, hooks []Hook, all bool) error {
	var errs []error
	for i := range hooks {
		h := hooks[i]
		if !all {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if h.Fn == nil {
			continue
		}
		err := h.Fn(ctx)
		if err == nil {
			continue
		}
		if h.Name != "" {
			err = fmt.Errorf("%s: %w", h.Name, err)
		}
		if !all {
			return err
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
