package garden

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dias-andre/garden/internal/lib"
	"github.com/dias-andre/garden/internal/scheds"
)

// implements scheds.SchedulerSourceWithRetry
type localSource[T any] struct {
	mu   sync.Mutex
	cond *sync.Cond
	fifo *lib.Fifo[queueJob[T]]

	maxRetries int
	// accepted items that have not succeeded or failed yet
	pending int

	closed   bool
	draining bool

	// set by start
	ctx    context.Context
	cancel context.CancelFunc
}

// start derives the context of a run. Cancelling it closes the source.
func (s *localSource[T]) start(parent context.Context) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(parent)
	s.ctx, s.cancel = ctx, cancel
	context.AfterFunc(ctx, s.close)
	return ctx
}

// stopped must be called with mu held.
func (s *localSource[T]) stopped() bool {
	return s.closed || (s.ctx != nil && s.ctx.Err() != nil)
}

func (s *localSource[T]) hookContext() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(s.ctx)
}

// abandoned reports whether the source was stopped before all items finished.
func (s *localSource[T]) abandoned() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped() && s.pending > 0
}

// reserve counts a new item as pending before it is committed, so a drain
// cannot finish while the CommitPending hook is still running.
func (s *localSource[T]) reserve() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() {
		return ErrQueueClosed
	}
	if s.draining {
		return ErrQueueDraining
	}
	s.pending++
	return nil
}

// restore queues jobs which are already committed. It accepts all or none.
func (s *localSource[T]) restore(jobs []queueJob[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() {
		return ErrQueueClosed
	}
	if s.draining {
		return ErrQueueDraining
	}
	for _, job := range jobs {
		s.fifo.Push(job)
	}
	s.pending += len(jobs)
	s.cond.Broadcast()
	return nil
}

// Done releases a pending item.
func (s *localSource[T]) Done(queueJob[T]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending--
	s.cond.Broadcast()
}

func (s *localSource[T]) pushJob(job queueJob[T]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrQueueClosed
	}
	s.fifo.Push(job)
	s.cond.Broadcast()
	return nil
}

func (s *localSource[T]) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	// cancelled under the lock, so whoever sees the source closed also sees it
	if s.cancel != nil {
		s.cancel()
	}
	s.cond.Broadcast()
}

func (s *localSource[T]) enableDraining() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() {
		return ErrQueueClosed
	}
	s.draining = true
	s.cond.Broadcast()
	return nil
}

func (s *localSource[T]) Next(_ context.Context) (queueJob[T], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.fifo.Size() == 0 && !s.stopped() && !(s.draining && s.pending == 0) {
		s.cond.Wait()
	}

	if s.stopped() || s.fifo.Size() == 0 {
		var zero queueJob[T]
		return zero, false
	}

	return s.fifo.Pop()
}

func (s *localSource[T]) CanRetry(job queueJob[T], _ error) bool {
	if s.maxRetries > 0 && job.attempts < s.maxRetries {
		return true
	}
	return false
}

func (s *localSource[T]) EnqueueRetry(_ context.Context, job queueJob[T], err error) error {
	job.attempts++
	job.lastErr = err
	job.lastRetry = time.Now()
	return s.pushJob(job)
}

// PersistentHooks persist the state of each item. The contexts they receive are
// not cancelled when the queue stops, so that the last results can be saved.
type PersistentHooks[T any] struct {
	CommitPending func(ctx context.Context, item T) error
	CommitSuccess func(ctx context.Context, item T) error

	// CommitFailed is optional. retries is 0 if the item ran only once.
	CommitFailed func(ctx context.Context, item T, err error, retries int) error

	// OnHookError is optional. It receives the errors returned by CommitSuccess
	// and CommitFailed; errors from CommitPending are returned by Push.
	OnHookError func(ctx context.Context, item T, err error)
}

// PersistentQueue is a worker pool which records the state of each item through
// PersistentHooks. The queue stores nothing by itself and never reads from the
// store: load pending items in your own code and hand them to Restore.
type PersistentQueue[T any] struct {
	workerFn  func(context.Context, T) error
	source    *localSource[T]
	scheduler *scheds.Scheduler[queueJob[T]]

	hooks PersistentHooks[T]
}

// NewPersistentQueue creates a queue which runs fn with count workers and records
// the state of each item through h. The context received by fn is described in
// WorkerFn; an interrupted item gets no commit, so it stays pending. It returns
// an error if count is not positive or if CommitPending or CommitSuccess is nil.
// No worker starts before Serve.
func NewPersistentQueue[T any](fn func(context.Context, T) error, count int, h PersistentHooks[T]) (*PersistentQueue[T], error) {
	if count <= 0 {
		return nil, errors.New("count must be positive")
	}
	if h.CommitPending == nil {
		return nil, errors.New("CommitPending is required")
	}
	if h.CommitSuccess == nil {
		return nil, errors.New("CommitSuccess is required")
	}

	fifo := lib.NewFifo[queueJob[T]]()
	sq := &PersistentQueue[T]{
		workerFn: fn,
		source: &localSource[T]{
			fifo: fifo,
		},
		scheduler: &scheds.Scheduler[queueJob[T]]{
			WorkerFn: func(ctx context.Context, job queueJob[T]) error {
				return fn(ctx, job.item)
			},
			WorkerCount: count,
		},
	}
	sq.source.cond = sync.NewCond(&sq.source.mu)
	sq.scheduler.Source = sq.source
	sq.hooks = h

	sq.scheduler.OnSuccessHook = func(ctx context.Context, qj queueJob[T]) {
		ctx = context.WithoutCancel(ctx)
		if err := sq.hooks.CommitSuccess(ctx, qj.item); err != nil {
			sq.hookError(ctx, qj.item, fmt.Errorf("commit success: %w", err))
		}
	}

	if sq.hooks.CommitFailed != nil {
		sq.scheduler.OnFailureHook = func(ctx context.Context, qj queueJob[T], err error) {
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
// CommitPending is not called if the queue is already closed or draining.
func (sq *PersistentQueue[T]) Push(item T) error {
	if err := sq.source.reserve(); err != nil {
		return err
	}
	job := queueJob[T]{item: item}
	if err := sq.hooks.CommitPending(sq.source.hookContext(), item); err != nil {
		sq.source.Done(job)
		return err
	}
	// The queue may have been closed meanwhile. The item is already committed,
	// so it stays pending in the store.
	if err := sq.source.pushJob(job); err != nil {
		sq.source.Done(job)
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
	return sq.source.restore(jobs)
}

// Serve starts processing and returns immediately. It must be called once.
// Cancelling ctx closes the queue: running items finish, since their context is
// not cancelled, and no other item is started.
func (sq *PersistentQueue[T]) Serve(ctx context.Context) {
	sq.scheduler.Start(sq.source.start(ctx))
}

// Shutdown closes the queue: running items finish, pending backoffs are
// interrupted and no other item is started. Unprocessed items are not reported
// as failed, so they remain pending in the store.
//
// It waits for the running items until ctx is done. Then their context is
// cancelled and ctx.Err() is returned without waiting for them to return.
func (sq *PersistentQueue[T]) Shutdown(ctx context.Context) error {
	sq.source.close()
	select {
	case <-sq.wait():
		return nil
	case <-ctx.Done():
		sq.scheduler.CancelWork()
		return ctx.Err()
	}
}

// DrainAndShutdown rejects new items and closes the queue once all accepted
// items have succeeded or failed.
//
// If ctx is done first, the queue is closed, the context of the running items is
// cancelled and ctx.Err() is returned. ErrQueueClosed means it was closed before
// the drain finished; it is returned only after the running items finish.
func (sq *PersistentQueue[T]) DrainAndShutdown(ctx context.Context) error {
	// a queue which is already closed may still have items running
	closed := sq.source.enableDraining() != nil
	select {
	case <-sq.wait():
		if closed || sq.source.abandoned() {
			return ErrQueueClosed
		}
		sq.source.close()
		return nil
	case <-ctx.Done():
		// closed first, so that a freed worker does not start another item
		sq.source.close()
		sq.scheduler.CancelWork()
		return ctx.Err()
	}
}

// wait returns a channel closed when the dispatcher and the workers return.
func (sq *PersistentQueue[T]) wait() <-chan struct{} {
	done := make(chan struct{})
	go func() {
		sq.scheduler.WaitRoutines()
		close(done)
	}()
	return done
}

// WithRetries sets how many times a failed item is retried, so it runs at most
// r+1 times. The default is 0. Call it before Serve.
func (sq *PersistentQueue[T]) WithRetries(r int) *PersistentQueue[T] {
	sq.source.maxRetries = r
	return sq
}

// WithRateLimit caps the whole pool at items jobs per interval. Starts are
// spread over the interval instead of coming in a burst. It panics if items or interval is not positive. Call it before
// Serve.
func (sq *PersistentQueue[T]) WithRateLimit(items int, interval time.Duration) *PersistentQueue[T] {
	sq.scheduler.WithRateLimit(items, interval)
	return sq
}

// WithBackoff sets the delay before each retry. b receives the number of the retry
// about to run, starting at 1. The worker waits during the delay. Call it before
// Serve.
func (sq *PersistentQueue[T]) WithBackoff(b func(int) time.Duration) *PersistentQueue[T] {
	sq.scheduler.OnBackoffHook = func(qj queueJob[T], ctx context.Context) {
		// attempts is incremented only when the job is re-enqueued
		backoff := b(qj.attempts + 1)
		if backoff > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
		}
	}
	return sq
}
