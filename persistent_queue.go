package garden

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// PersistentHooks persist the state of each item. The contexts they receive are
// not cancelled when the queue stops, so that the last results can be saved.
type PersistentHooks[T any] struct {
	// CommitPending is optional for a queue which is fed only by Restore. Push
	// returns an error without it.
	CommitPending func(ctx context.Context, item T) error
	CommitSuccess func(ctx context.Context, item T) error

	// CommitFailed is optional. retries is 0 if the item ran only once.
	CommitFailed func(ctx context.Context, item T, err error, retries int) error

	// OnHookError is optional. It receives the errors returned by CommitSuccess
	// and CommitFailed; errors from CommitPending are returned by Push.
	OnHookError func(ctx context.Context, item T, err error)
}

// PersistentQueue is a background queue which records the state of each item
// through PersistentHooks. The queue stores nothing by itself and never reads from the
// store: load pending items in your own code and hand them to Restore.
type PersistentQueue[T any] struct {
	engine engine[T]
	hooks  PersistentHooks[T]
}

// NewPersistentQueue creates a queue which runs fn with count workers and records
// the state of each item through h. The context received by fn is described in
// WorkerFn; an interrupted item gets no commit, so it stays pending. It returns
// an error if count is not positive or if CommitSuccess is nil.
// No worker starts before Serve.
func NewPersistentQueue[T any](fn func(context.Context, T) error, count int, h PersistentHooks[T]) (*PersistentQueue[T], error) {
	if count <= 0 {
		return nil, errors.New("count must be positive")
	}
	if h.CommitSuccess == nil {
		return nil, errors.New("CommitSuccess is required")
	}

	sq := &PersistentQueue[T]{engine: newEngine(fn, count), hooks: h}

	sq.engine.scheduler.OnSuccessHook = func(ctx context.Context, qj queueJob[T]) {
		ctx = context.WithoutCancel(ctx)
		if err := sq.hooks.CommitSuccess(ctx, qj.item); err != nil {
			sq.hookError(ctx, qj.item, fmt.Errorf("commit success: %w", err))
		}
	}

	if sq.hooks.CommitFailed != nil {
		sq.engine.scheduler.OnFailureHook = func(ctx context.Context, qj queueJob[T], err error) {
			ctx = context.WithoutCancel(ctx)
			if hookErr := sq.hooks.CommitFailed(ctx, qj.item, err, qj.attempts); hookErr != nil {
				sq.hookError(ctx, qj.item, fmt.Errorf("commit failed: %w", hookErr))
			}
		}
	}

	return sq, nil
}

func (sq *PersistentQueue[T]) hookError(ctx context.Context, item T, err error) {
	if sq.hooks.OnHookError != nil {
		sq.hooks.OnHookError(ctx, item, err)
	}
}

// Push commits the item as pending and queues it for processing.
//
// CommitPending is not called if the queue is already closed or draining. Push
// fails without that hook, so that nothing is queued unrecorded.
func (sq *PersistentQueue[T]) Push(item T) error {
	if sq.hooks.CommitPending == nil {
		return errors.New("Push requires the CommitPending hook")
	}
	source := sq.engine.source
	if err := source.reserve(); err != nil {
		return err
	}
	job := queueJob[T]{item: item}
	if err := sq.hooks.CommitPending(source.hookContext(), item); err != nil {
		source.Done(job)
		return err
	}
	// The queue may have been closed meanwhile. The item is already committed,
	// so it stays pending in the store.
	if err := source.pushJob(job); err != nil {
		source.Done(job)
	}
	return nil
}

// Restore queues items which are already pending in the store, such as the ones
// left by a previous run, without calling CommitPending. Either all items are
// accepted or none. It can be called before or after Serve.
//
// The queue does not detect duplicates: an item restored twice runs twice.
// Retries are counted again from zero.
func (sq *PersistentQueue[T]) Restore(items ...T) error {
	jobs := make([]queueJob[T], len(items))
	for i, item := range items {
		jobs[i] = queueJob[T]{item: item}
	}
	return sq.engine.source.add(jobs...)
}

// Serve starts processing and returns immediately. It must be called once.
// Cancelling ctx closes the queue: running items finish, since their context is
// not cancelled, and no other item is started.
func (sq *PersistentQueue[T]) Serve(ctx context.Context) {
	sq.engine.serve(ctx)
}

// Shutdown closes the queue: running items finish, pending backoffs are
// interrupted and no other item is started. Unprocessed items are not reported
// as failed, so they remain pending in the store.
//
// It waits for the running items until ctx is done. Then their context is
// cancelled and ctx.Err() is returned without waiting for them to return.
func (sq *PersistentQueue[T]) Shutdown(ctx context.Context) error {
	return sq.engine.shutdown(ctx)
}

// DrainAndShutdown rejects new items and closes the queue once all accepted
// items have succeeded or failed.
//
// If ctx is done first, the queue is closed, the context of the running items is
// cancelled and ctx.Err() is returned. ErrQueueClosed means it was closed before
// the drain finished; it is returned only after the running items finish.
func (sq *PersistentQueue[T]) DrainAndShutdown(ctx context.Context) error {
	return sq.engine.drainAndShutdown(ctx)
}

// WithRetries sets how many times a failed item is retried, so it runs at most
// r+1 times. The default is 0. Call it before Serve.
func (sq *PersistentQueue[T]) WithRetries(r int) *PersistentQueue[T] {
	sq.engine.source.maxRetries = r
	return sq
}

// WithRateLimit caps the whole pool at items jobs per interval. Starts are
// spread over the interval instead of coming in a burst. It panics if items or
// interval is not positive. Call it before Serve.
func (sq *PersistentQueue[T]) WithRateLimit(items int, interval time.Duration) *PersistentQueue[T] {
	sq.engine.scheduler.WithRateLimit(items, interval)
	return sq
}

// WithBackoff sets the delay before each retry. b receives the number of the retry
// about to run, starting at 1. The worker waits during the delay. Call it before
// Serve.
func (sq *PersistentQueue[T]) WithBackoff(b func(int) time.Duration) *PersistentQueue[T] {
	sq.engine.setBackoff(b)
	return sq
}
