package garden

import (
	"context"
	"time"

	"github.com/dias-andre/garden/internal/scheds"
)

// engine runs the items of a localSource with a scheduler. It holds what Queue
// and PersistentQueue have in common.
type engine[T any] struct {
	source    *localSource[T]
	scheduler *scheds.Scheduler[queueJob[T]]
}

func newEngine[T any](fn func(context.Context, T) error, count int) engine[T] {
	source := newLocalSource[T]()
	return engine[T]{
		source: source,
		scheduler: &scheds.Scheduler[queueJob[T]]{
			Source:      source,
			WorkerCount: count,
			WorkerFn: func(ctx context.Context, job queueJob[T]) error {
				return fn(ctx, job.item)
			},
		},
	}
}

func (e engine[T]) serve(ctx context.Context) {
	e.scheduler.Start(e.source.start(ctx))
}

func (e engine[T]) shutdown(ctx context.Context) error {
	e.source.close()
	select {
	case <-e.wait():
		return nil
	case <-ctx.Done():
		e.scheduler.CancelWork()
		return ctx.Err()
	}
}

func (e engine[T]) drainAndShutdown(ctx context.Context) error {
	// a queue which is already closed may still have items running
	closed := e.source.enableDraining() != nil
	// the source is closed on every path, which also releases its context
	defer e.source.close()

	select {
	case <-e.wait():
		// closed before the drain, or before every item was processed
		if closed || e.source.abandoned() {
			return ErrQueueClosed
		}
		return nil
	case <-ctx.Done():
		// closed first, so that a freed worker does not start another item
		e.source.close()
		e.scheduler.CancelWork()
		return ctx.Err()
	}
}

// wait returns a channel closed when the dispatcher and the workers return.
func (e engine[T]) wait() <-chan struct{} {
	done := make(chan struct{})
	go func() {
		e.scheduler.WaitRoutines()
		close(done)
	}()
	return done
}

func (e engine[T]) setBackoff(b func(int) time.Duration) {
	if b == nil {
		e.scheduler.OnBackoffHook = nil
		return
	}
	e.scheduler.OnBackoffHook = func(job queueJob[T], ctx context.Context) {
		// attempts is incremented only when the job is re-enqueued
		if backoff := b(job.attempts + 1); backoff > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
			}
		}
	}
}
