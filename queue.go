// Package garden provides a small, generic worker pool for processing items
// with built-in support for retries and graceful shutdown.
//
// It's designed for small to medium workloads where you need concurrent
// processing without the overhead of a full message broker.
package garden

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dias-andre/garden/internal/lib"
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

type queueJob[T any] struct {
	item      T
	attempts  int
	lastErr   error
	lastRetry time.Time
}

// Queue is a generic worker pool that processes items concurrently.
// It supports automatic retries with exponential backoff and graceful shutdown.
// It uses an internal slice (protected by mutex) as an unbounded input buffer
// and a fixed-size channel to distribute work to workers. This hybrid approach
// allows producers to push items without blocking while preventing workers
// from being overwhelmed.
type Queue[T any] struct {
	mu              sync.Mutex
	cond            *sync.Cond
	workersWG       sync.WaitGroup
	dispatchedItems chan queueJob[T]

	closed   bool
	draining bool

	internalCtx       context.Context
	internalCtxCancel context.CancelFunc
	workCtx           context.Context
	workCancel        context.CancelFunc

	jobs        []queueJob[T]
	pendingJobs atomic.Int64
	workerFn    func(context.Context, T) error
	workerCount int

	retriesEnabled bool
	maxRetries     int
	backoffFn      func(int) time.Duration
	onDeadLetterFn func(item T, err error, attempts int)

	// rate limit
	useRateLimit bool
	rateLimiter  *lib.RateLimiter
}

// stopped must be called with mu held.
func (q *Queue[T]) stopped() bool {
	return q.closed || (q.internalCtx != nil && q.internalCtx.Err() != nil)
}

func (q *Queue[T]) isStopped() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stopped()
}

func (q *Queue[T]) pushJobInternal(j queueJob[T]) error {
	q.mu.Lock()
	if q.stopped() {
		q.mu.Unlock()
		return ErrQueueClosed
	}

	if q.draining && j.attempts == 0 {
		q.mu.Unlock()
		return ErrQueueDraining
	}

	// only accepted items are pending, and retries are already counted
	if j.attempts == 0 {
		q.pendingJobs.Add(1)
	}
	q.jobs = append(q.jobs, j)
	q.mu.Unlock()
	q.cond.Signal()
	return nil
}

func (q *Queue[T]) retryJob(j queueJob[T]) error {
	return q.pushJobInternal(j)
}

func (q *Queue[T]) popJob() (queueJob[T], bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.jobs) == 0 && !q.stopped() && !q.draining {
		q.cond.Wait()
	}
	var zero queueJob[T]
	if q.stopped() || len(q.jobs) == 0 {
		return zero, false
	}
	job := q.jobs[0]
	q.jobs[0] = zero
	q.jobs = q.jobs[1:]
	if cap(q.jobs) > 64 && len(q.jobs) <= cap(q.jobs)/4 {
		newJobs := make([]queueJob[T], len(q.jobs), len(q.jobs)*2)
		copy(newJobs, q.jobs)
		q.jobs = newJobs
	}
	return job, true
}

func (q *Queue[T]) processJob(job queueJob[T]) {
	err := q.workerFn(q.workCtx, job.item)

	// interrupted by the queue: the item neither succeeded nor failed
	if err != nil && q.workCtx.Err() != nil {
		return
	}

	if err != nil {
		if job.attempts < q.maxRetries && q.retriesEnabled {
			backoff := time.Duration(0)
			job.attempts++
			job.lastErr = err
			job.lastRetry = time.Now()

			if q.backoffFn != nil {
				backoff = q.backoffFn(job.attempts)
			}
			if backoff > 0 {
				select {
				case <-time.After(backoff):
				case <-q.internalCtx.Done():
					return
				}
			}

			// once stopped, the job is discarded like the ones still queued
			if q.internalCtx.Err() != nil {
				return
			}
			if err := q.retryJob(job); err != nil && q.internalCtx.Err() == nil {
				if q.onDeadLetterFn != nil {
					q.onDeadLetterFn(job.item, err, job.attempts)
				}
				q.pendingJobs.Add(-1)
			}
			return
		}
		if q.onDeadLetterFn != nil {
			q.onDeadLetterFn(job.item, err, job.attempts)
		}
		q.pendingJobs.Add(-1)
		return
	}
	q.pendingJobs.Add(-1)
}

func (q *Queue[T]) startWorkers() {
	for i := 0; i < q.workerCount; i++ {
		q.workersWG.Add(1)
		go func(id int, items <-chan queueJob[T]) {
			defer q.workersWG.Done()
			for job := range items {
				if q.useRateLimit && q.internalCtx.Err() == nil {
					// an error means the queue stopped, which is checked below
					_ = q.rateLimiter.Wait(q.internalCtx)
				}
				if q.internalCtx.Err() != nil {
					continue
				}
				q.processJob(job)
			}
		}(i, q.dispatchedItems)
	}
}

func (q *Queue[T]) startDispatcher(ctx context.Context) {
	q.dispatchedItems = make(chan queueJob[T], 100)
	q.workersWG.Go(func() {
		defer close(q.dispatchedItems)
		for {
			item, ok := q.popJob()
			if !ok {
				if q.isStopped() || q.pendingJobs.Load() == 0 {
					return
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			select {
			case q.dispatchedItems <- item:
			case <-ctx.Done():
				return
			}
		}
	})
}

func (q *Queue[T]) cancelWork() {
	if q.workCancel != nil {
		q.workCancel()
	}
}

// NewQueue creates a new worker pool with the given worker function and worker count.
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
	q := &Queue[T]{}
	q.cond = sync.NewCond(&q.mu)
	q.workerFn = fn
	q.workerCount = count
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
	q.maxRetries = r
	q.retriesEnabled = true
	return q
}

// WithBackoff configures the backoff function which calculates the delay between retries.
func (q *Queue[T]) WithBackoff(b func(int) time.Duration) *Queue[T] {
	q.backoffFn = b
	return q
}

// OnDeadLetter sets the handler for items which failed for good. It receives the
// last error and the number of retries made: 0 if the item ran only once.
func (q *Queue[T]) OnDeadLetter(dt func(item T, err error, retries int)) *Queue[T] {
	q.onDeadLetterFn = dt
	return q
}

// WithRateLimit caps the whole pool at items jobs per interval. Starts are
// spread over the interval instead of coming in a burst. It panics if items or
// interval is not positive.
func (q *Queue[T]) WithRateLimit(items int, interval time.Duration) *Queue[T] {
	q.rateLimiter = lib.NewRateLimiter(items, interval)
	q.useRateLimit = true
	return q
}

// Push adds an item to the queue for processing
//
// Returns ErrQueueClosed if the queue has been closed, or ErrQueueDraining
// if the queue is in draining mode.
func (q *Queue[T]) Push(item T) error {
	newJob := queueJob[T]{
		item:     item,
		attempts: 0, // new job
	}
	return q.pushJobInternal(newJob)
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
	job, status := q.popJob()
	if status {
		// the caller takes the item over, so a drain must not wait for it
		q.pendingJobs.Add(-1)
	}
	return job.item, status
}

// Close closes the queue immediately and stops all workers.
// After Close(), Push() will return ErrQueueClosed.
// Items not yet dispatched to workers are discarded.
//
// For graceful shutdown that processes remaining items, use DrainAndShutdown instead.
func (q *Queue[T]) Close() {
	q.mu.Lock()
	q.closed = true
	// cancelled under the lock, so whoever sees the queue closed also sees it
	if q.internalCtxCancel != nil {
		q.internalCtxCancel()
	}
	q.mu.Unlock()
	q.cond.Broadcast()
}

// Serve starts the worker pool and begins processing items from the queue.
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
	newCtx, newCancel := context.WithCancel(ctx)
	q.mu.Lock()
	q.internalCtx = newCtx
	q.internalCtxCancel = newCancel
	q.workCtx, q.workCancel = context.WithCancel(context.WithoutCancel(q.internalCtx))
	q.mu.Unlock()
	// wakes the dispatcher when ctx is cancelled
	context.AfterFunc(newCtx, q.Close)

	q.startDispatcher(q.internalCtx)

	q.startWorkers()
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
	q.Close()
	done := make(chan struct{})
	go func() {
		q.workersWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		q.cancelWork()
		return ctx.Err()
	}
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
	q.mu.Lock()
	// a queue which is already closed may still have items running
	closed := q.stopped()
	q.draining = true
	q.cond.Broadcast()
	q.mu.Unlock()

	done := make(chan struct{})
	go func() {
		q.workersWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		// closed before the drain, or before every item was processed
		if closed || (q.isStopped() && q.pendingJobs.Load() > 0) {
			return ErrQueueClosed
		}
		q.Close()
		return nil
	case <-ctx.Done():
		// closed first, so that a freed worker does not start another item
		q.Close()
		q.cancelWork()
		return ctx.Err()
	}
}
