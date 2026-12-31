// Package garden runs background jobs inside your own process, with retries,
// backoff, dead letters, rate limiting and graceful shutdown.
//
// Queue keeps the items in memory. PersistentQueue also records the state of each
// item through hooks, in the storage of your choice.
//
// It's designed for small to medium workloads where you need concurrent
// processing without the overhead of a full message broker.
package garden

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrQueueClosed is returned when trying to push to closed queue.
	ErrQueueClosed = errors.New("queue closed")
	// ErrQueueDraining is returned when trying to push during drain shutdown.
	ErrQueueDraining = errors.New("queue draining")
)

type (
	// WorkerFn is the function type that processes items from queue.
	// It should return an error if processing fails (which may trigger retries).
	// Wrap the error with Permanent to fail without retrying.
	//
	// ctx keeps the values of the Serve context, but not its cancellation: it is
	// cancelled only when the deadline of Shutdown or DrainAndShutdown expires.
	// Cancellation is cooperative, so a function which ignores ctx keeps running.
	// An error returned after ctx is cancelled counts as an interruption: the item
	// is not retried nor sent to the dead letter handler.
	WorkerFn[T any]     func(context.Context, T) error
	DeadLetterFn[T any] func(item T, err error, retries int)
	BackoffFn           func(int) time.Duration
)

// dispatchBuffer is how many items of a Queue may wait for a free worker.
const dispatchBuffer = 100

// Queue is a generic in-memory queue which processes items in the background.
// It supports automatic retries with backoff and graceful shutdown.
// Items wait in an unbounded buffer, so producers never block, and a bounded
// channel hands them over to the workers.
type Queue[T any] struct {
	engine engine[T]
}

// NewQueue creates a queue with the given worker function and worker count.
//
// The workerFn is called for each item in the queue. If it returns an error,
// the item will be retried (if retries are configured) or sent to the dead letter handler.
//
// Example:
//
//	// func sendEmail(ctx context.Context, e Email) error
//	q := garden.NewQueue(sendEmail, 4)
//
// NewQueue panics if count is not positive.
func NewQueue[T any](fn WorkerFn[T], count int) *Queue[T] {
	if count <= 0 {
		panic("garden: worker count must be positive")
	}
	q := &Queue[T]{engine: newEngine(fn, count)}
	q.engine.scheduler.Buffer = dispatchBuffer
	return q
}

// WithRetries configures the maximum number of retry attempts for failed items.
// Default is 0 (no retries). The first attempt is not a retry, so an item runs
// at most r+1 times.
//
// Example:
// q := garden.NewQueue[Email](sendEmail, 4)
//
//	.WithRetries(3)
//	.WithBackoff(exponentialBackoff)
func (q *Queue[T]) WithRetries(r int) *Queue[T] {
	q.engine.source.maxRetries = r
	return q
}

// WithBackoff configures the backoff function which calculates the delay between retries.
func (q *Queue[T]) WithBackoff(b func(int) time.Duration) *Queue[T] {
	q.engine.setBackoff(b)
	return q
}

// OnDeadLetter sets the handler for items which failed for good. It receives the
// last error and the number of retries made: 0 if the item ran only once.
func (q *Queue[T]) OnDeadLetter(dt func(item T, err error, retries int)) *Queue[T] {
	q.engine.scheduler.OnFailureHook = nil
	if dt != nil {
		q.engine.scheduler.OnFailureHook = func(_ context.Context, job queueJob[T], err error) {
			dt(job.item, err, job.attempts)
		}
	}
	return q
}

// WithRateLimit caps the whole pool at items jobs per interval. Starts are
// spread over the interval instead of coming in a burst. It panics if items or
// interval is not positive.
func (q *Queue[T]) WithRateLimit(items int, interval time.Duration) *Queue[T] {
	q.engine.scheduler.WithRateLimit(items, interval)
	return q
}

// Push adds an item to the queue for processing
//
// Returns ErrQueueClosed if the queue has been closed, or ErrQueueDraining
// if the queue is in draining mode.
func (q *Queue[T]) Push(item T) error {
	return q.engine.source.add(queueJob[T]{item: item})
}

// Pop removes and returns the next item from the queue.
//
// It blocks until an item is available, the queue is closed, or draining mode
// is entered with no items remaining.
//
// Pop returns (item, true) if an item was successfully retrieved.
// It returns (zero, false) if the queue is closed, even with items still buffered,
// or in draining mode with no items left.
func (q *Queue[T]) Pop() (T, bool) {
	job, ok := q.engine.source.take()
	return job.item, ok
}

// Close closes the queue immediately and stops all workers.
// After Close(), Push() will return ErrQueueClosed.
// Items not yet dispatched to workers are discarded.
//
// For graceful shutdown that processes remaining items, use DrainAndShutdown instead.
func (q *Queue[T]) Close() {
	q.engine.source.close()
}

// Serve starts the workers and begins processing items from the queue.
//
// It starts the configured number of workers in separate goroutines and creates
// a dispatcher that pulls items from the queue and sends them to workers.
// Workers will continue processing until the queue is closed or the context is cancelled.
//
// Cancelling ctx closes the queue, as Close does: running items finish, since
// their context is not cancelled, and the remaining ones are discarded. To
// process them all, call DrainAndShutdown without cancelling ctx first.
//
// Serve is non-blocking and returns immediately. Call Shutdown() or DrainAndShutdown()
// to stop the workers.
//
// Example:
//
//	ctx, cancel := context.WithCancel(context.Background())
//	defer cancel()
//
//	q := garden.NewQueue[Email](sendEmail, 4)
//	q.Serve(ctx)
//
//	// Push items to be processed
//	q.Push(email1)
//	q.Push(email2)
//
//	// Gracefully shutdown when done
//	q.DrainAndShutdown(context.Background())
func (q *Queue[T]) Serve(ctx context.Context) {
	q.engine.serve(ctx)
}

// Shutdown closes the queue immediately and stops all workers.
// It waits up to the context deadline for workers to finish.
// Items not yet dispatched to workers are discarded.
// Push() will return ErrQueueClosed after this call.
//
// If ctx is done first, the context of the running items is cancelled and
// ctx.Err() is returned without waiting for them to return.
// Use DrainAndShutdown for graceful shutdown that processes remaining items.
//
// Example:
// ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)
// defer cancel()
//
//	if err := queue.Shutdown(ctx); err != nil {
//	  log.Printf("shutdown timeout: %v", err)
//	}
func (q *Queue[T]) Shutdown(ctx context.Context) error {
	return q.engine.shutdown(ctx)
}

// DrainAndShutdown gracefully shuts down the queue by processing all remaining items
// before stopping workers.
//
// It enters draining mode, which rejects new Push() calls but continues processing
// items already in the queue. Workers stop only after all items are processed.
//
// If ctx is done before all items are processed, the queue is closed, the context
// of the running items is cancelled and ctx.Err() is returned without waiting
// for them to return.
// ErrQueueClosed means the queue was closed before the drain finished; it is
// returned only after the running items finish.
//
// Example:
//
//	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
//	defer cancel()
//	if err := q.DrainAndShutdown(ctx); err == context.DeadlineExceeded {
//		log.Println("drain timeout, some items may be lost")
//	}
func (q *Queue[T]) DrainAndShutdown(ctx context.Context) error {
	return q.engine.drainAndShutdown(ctx)
}
